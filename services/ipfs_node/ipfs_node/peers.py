"""Known peers and the HTTP client used to talk to them."""
import threading
import time
from dataclasses import dataclass, field
from typing import Optional

import httpx

from .config import normalize_url
from .storage import Storage

# A node asks a peer for data with this header so the peer answers only from
# its own storage and does not forward the request (no request loops).
LOCAL_ONLY_HEADER = "X-IPFS-Local-Only"


@dataclass
class PeerState:
    url: str
    bootstrap: bool = False
    alive: bool = False
    failures: int = 0
    last_seen: Optional[float] = None
    added_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict:
        return {"url": self.url, "alive": self.alive, "bootstrap": self.bootstrap,
                "failures": self.failures, "last_seen": self.last_seen}


class PeerRegistry:
    """Thread-safe set of peers. Bootstrap peers (IPFS_PEER) are never forgotten;
    discovered peers are persisted and pruned after a long silence."""

    def __init__(self, self_url: str, bootstrap: list[str], storage: Optional[Storage] = None,
                 prune_after: float = 300.0):
        self.self_url = normalize_url(self_url)
        self._storage = storage
        self._prune_after = prune_after
        self._lock = threading.Lock()
        self._peers: dict[str, PeerState] = {}
        for url in bootstrap:
            self.add(url, bootstrap=True)
        if storage is not None:
            for url in storage.load_peers():
                self.add(url)

    def add(self, url: str, bootstrap: bool = False) -> bool:
        """Add a peer; return True if it was not known before."""
        url = normalize_url(url or "")
        if not url or url == self.self_url or not url.startswith(("http://", "https://")):
            return False
        with self._lock:
            if url in self._peers:
                self._peers[url].bootstrap |= bootstrap
                return False
            self._peers[url] = PeerState(url=url, bootstrap=bootstrap)
        if self._storage is not None and not bootstrap:
            self._storage.save_peer(url)
        return True

    def mark_alive(self, url: str) -> None:
        with self._lock:
            peer = self._peers.get(normalize_url(url))
            if peer:
                peer.alive, peer.failures, peer.last_seen = True, 0, time.time()

    def mark_failed(self, url: str) -> None:
        with self._lock:
            peer = self._peers.get(normalize_url(url))
            if peer:
                peer.alive = False
                peer.failures += 1

    def urls(self) -> list[str]:
        with self._lock:
            return sorted(self._peers)

    def alive_urls(self) -> list[str]:
        with self._lock:
            return sorted(u for u, p in self._peers.items() if p.alive)

    def candidates(self, prefer: Optional[str] = None) -> list[str]:
        """Peers to ask for data: the preferred one, then live peers, then the rest."""
        with self._lock:
            ordered = sorted(self._peers.values(), key=lambda p: (not p.alive, p.failures, p.url))
            urls = [p.url for p in ordered]
        if prefer:
            prefer = normalize_url(prefer)
            urls = [prefer] + [u for u in urls if u != prefer]
        return urls

    def prune(self) -> list[str]:
        """Forget discovered peers that have not answered for prune_after seconds."""
        now, removed = time.time(), []
        with self._lock:
            for url, p in list(self._peers.items()):
                last = p.last_seen or p.added_at
                if not p.bootstrap and not p.alive and now - last > self._prune_after:
                    del self._peers[url]
                    removed.append(url)
        if self._storage is not None:
            for url in removed:
                self._storage.delete_peer(url)
        return removed

    def snapshot(self) -> list[dict]:
        with self._lock:
            return [self._peers[u].to_dict() for u in sorted(self._peers)]


class PeerClient:
    def __init__(self, http: Optional[httpx.Client] = None, timeout: float = 10.0):
        # trust_env=False: node-to-node traffic never goes through an HTTP proxy from the env
        self.http = http or httpx.Client(timeout=timeout, trust_env=False)

    def fetch_block(self, peer: str, cid: str) -> Optional[bytes]:
        r = self.http.get(f"{peer}/blocks/{cid}", headers={LOCAL_ONLY_HEADER: "1"})
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.content

    def fetch_manifest(self, peer: str, cid: str) -> Optional[bytes]:
        r = self.http.get(f"{peer}/manifests/{cid}", headers={LOCAL_ONLY_HEADER: "1"})
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.content

    def list_manifests(self, peer: str) -> list[str]:
        r = self.http.get(f"{peer}/manifests")
        r.raise_for_status()
        return list(r.json()["cids"])

    def announce(self, peer: str, self_url: str, known: list[str]) -> list[str]:
        r = self.http.post(f"{peer}/peers/announce", json={"url": self_url, "peers": known})
        r.raise_for_status()
        return list(r.json()["peers"])

    def replicate(self, peer: str, cid: str, source: str) -> dict:
        r = self.http.post(f"{peer}/replicate", json={"cid": cid, "source": source})
        r.raise_for_status()
        return r.json()

    def close(self) -> None:
        self.http.close()
