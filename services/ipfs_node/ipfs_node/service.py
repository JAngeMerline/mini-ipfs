"""Node logic: storing files, finding data on peers, replication and peer discovery."""
import logging
import threading
from typing import BinaryIO, Iterator, Optional

import httpx

from .chunker import iter_chunks
from .cid import compute_cid, is_valid_cid
from .manifest import ChunkRef, Manifest, MissingBlockError, assemble
from .peers import PeerClient, PeerRegistry
from .storage import Storage

log = logging.getLogger("ipfs_node")

PEER_ERRORS = (httpx.HTTPError, ValueError, KeyError)


class ManifestNotFound(LookupError):
    def __init__(self, cid: str):
        super().__init__(f"manifest {cid} not found on this node or its peers")
        self.cid = cid


class NodeService:
    def __init__(self, storage: Storage, registry: PeerRegistry, client: PeerClient,
                 chunk_size: int, self_url: str):
        self.storage = storage
        self.registry = registry
        self.client = client
        self.chunk_size = chunk_size
        self.self_url = self_url

    # ---------------------------------------------------------------- upload
    def add_file(self, stream: BinaryIO, name: str, content_type: str) -> tuple[str, Manifest]:
        """Chunk a stream, store its blocks, then its manifest. Returns (manifest CID, manifest)."""
        refs, total = [], 0
        for chunk in iter_chunks(stream, self.chunk_size):
            ref = ChunkRef.of(chunk)
            self.storage.put_block(ref.cid, chunk)
            refs.append(ref)
            total += ref.size
        manifest = Manifest(name=name, content_type=content_type, size=total,
                            chunk_size=self.chunk_size, chunks=tuple(refs))
        raw = manifest.to_bytes()
        cid = compute_cid(raw)
        self.storage.put_manifest(cid, raw, manifest.name, manifest.size)
        log.info("stored file %s (%s, %d bytes, %d chunks)", cid, name, total, len(refs))
        return cid, manifest

    # ------------------------------------------------------------- retrieval
    def get_block(self, cid: str, local_only: bool = False,
                  prefer: Optional[str] = None) -> Optional[bytes]:
        """Block from local storage; failing that, from a peer (verified and saved locally)."""
        data = self.storage.get_block(cid)
        if data is not None or local_only:
            return data
        for peer in self.registry.candidates(prefer):
            try:
                data = self.client.fetch_block(peer, cid)
            except PEER_ERRORS as exc:
                self.registry.mark_failed(peer)
                log.debug("peer %s failed for block %s: %s", peer, cid, exc)
                continue
            self.registry.mark_alive(peer)
            if data is None:
                continue
            if compute_cid(data) != cid:
                log.warning("peer %s sent a block that does not match CID %s", peer, cid)
                continue
            self.storage.put_block(cid, data)
            log.info("fetched block %s from %s", cid, peer)
            return data
        return None

    def get_manifest_bytes(self, cid: str, local_only: bool = False,
                           prefer: Optional[str] = None) -> Optional[bytes]:
        """Raw manifest bytes, locally or from a peer. A peer's copy is verified but
        not stored here: a stored manifest means all blocks are stored (see ensure_local)."""
        raw = self.storage.get_manifest(cid)
        if raw is not None or local_only:
            return raw
        for peer in self.registry.candidates(prefer):
            try:
                raw = self.client.fetch_manifest(peer, cid)
            except PEER_ERRORS:
                self.registry.mark_failed(peer)
                continue
            self.registry.mark_alive(peer)
            if raw is not None and compute_cid(raw) == cid:
                Manifest.from_bytes(raw)  # reject garbage early
                return raw
        return None

    def ensure_local(self, cid: str, prefer: Optional[str] = None) -> Manifest:
        """Make sure this node holds the whole file: fetch the manifest and any missing
        blocks from peers, then store the manifest. Raises ManifestNotFound / MissingBlockError."""
        raw = self.get_manifest_bytes(cid, prefer=prefer)
        if raw is None:
            raise ManifestNotFound(cid)
        manifest = Manifest.from_bytes(raw)
        if self.storage.has_manifest(cid):
            return manifest
        present = self.storage.existing_blocks({c.cid for c in manifest.chunks})
        for ref in manifest.chunks:
            if ref.cid in present:
                continue
            if self.get_block(ref.cid, prefer=prefer) is None:
                raise MissingBlockError(ref.cid)
            present.add(ref.cid)
        self.storage.put_manifest(cid, raw, manifest.name, manifest.size)
        log.info("pinned file %s (%s)", cid, manifest.name)
        return manifest

    def iter_file(self, manifest: Manifest) -> Iterator[bytes]:
        return assemble(manifest, self.get_block)

    def status(self, cid: str) -> dict:
        raw = self.storage.get_manifest(cid)
        if raw is None:
            return {"cid": cid, "pinned": False, "blocks_total": None, "blocks_local": None}
        manifest = Manifest.from_bytes(raw)
        cids = {c.cid for c in manifest.chunks}
        return {"cid": cid, "pinned": True, "blocks_total": len(manifest.chunks),
                "blocks_local": len(self.storage.existing_blocks(cids))
                if cids else 0}

    # ----------------------------------------------------------- replication
    def replicate_to_peers(self, cid: str) -> list[dict]:
        """Ask every known peer to pull the file from us now."""
        results = []
        for peer in self.registry.urls():
            try:
                self.client.replicate(peer, cid, self.self_url)
            except PEER_ERRORS as exc:
                self.registry.mark_failed(peer)
                log.warning("replication of %s to %s failed: %s", cid, peer, exc)
                results.append({"peer": peer, "ok": False, "error": str(exc)})
                continue
            self.registry.mark_alive(peer)
            results.append({"peer": peer, "ok": True, "error": None})
        return results

    def sync_from_peers(self) -> int:
        """Pull every file a live peer has and we lack. Returns how many were pulled."""
        local = set(self.storage.list_manifests())
        pulled = 0
        for peer in self.registry.alive_urls():
            try:
                remote = self.client.list_manifests(peer)
            except PEER_ERRORS:
                self.registry.mark_failed(peer)
                continue
            for cid in remote:
                if cid in local or not is_valid_cid(cid):
                    continue
                try:
                    self.ensure_local(cid, prefer=peer)
                except Exception as exc:  # keep syncing the rest
                    log.warning("sync of %s from %s failed: %s", cid, peer, exc)
                    continue
                local.add(cid)
                pulled += 1
        return pulled

    # ------------------------------------------------------------ discovery
    def handle_announce(self, url: str, peers: list[str]) -> list[str]:
        """A peer introduced itself: remember it and the peers it knows; tell it ours."""
        if self.registry.add(url):
            log.info("new peer joined: %s", url)
        self.registry.mark_alive(url)
        for other in peers:
            if self.registry.add(other):
                log.info("discovered peer %s via %s", other, url)
        return [self.self_url] + self.registry.urls()

    def gossip(self) -> None:
        """Announce ourselves to every known peer and learn the peers they know."""
        for peer in self.registry.urls():
            try:
                theirs = self.client.announce(peer, self.self_url, self.registry.urls())
            except PEER_ERRORS:
                self.registry.mark_failed(peer)
                continue
            self.registry.mark_alive(peer)
            for other in theirs:
                if self.registry.add(other):
                    log.info("discovered peer %s via %s", other, peer)
        for gone in self.registry.prune():
            log.info("forgot silent peer %s", gone)


class BackgroundSync(threading.Thread):
    """Periodically gossips with peers and pulls files this node is missing."""

    def __init__(self, service: NodeService, interval: float):
        super().__init__(name="ipfs-sync", daemon=True)
        self.service = service
        self.interval = interval
        self._stop = threading.Event()

    def run(self) -> None:
        while True:
            try:
                self.service.gossip()
                pulled = self.service.sync_from_peers()
                if pulled:
                    log.info("sync pulled %d file(s) from peers", pulled)
            except Exception:
                log.exception("background sync failed")
            if self._stop.wait(self.interval):
                return

    def stop(self) -> None:
        self._stop.set()
