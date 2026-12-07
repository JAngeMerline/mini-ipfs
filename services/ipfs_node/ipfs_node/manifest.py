"""File manifests: the ordered list of chunk CIDs that make up a file."""
import json
from dataclasses import dataclass
from typing import Callable, Iterator, Optional

from .chunker import split_into_chunks
from .cid import compute_cid, is_valid_cid

MANIFEST_VERSION = 1


class ManifestError(ValueError):
    """The manifest bytes are not a valid manifest."""


class BlockIntegrityError(Exception):
    """A block does not match the CID or size the manifest gives for it."""

    def __init__(self, cid: str, reason: str):
        super().__init__(f"block {cid}: {reason}")
        self.cid = cid


class MissingBlockError(LookupError):
    """A block of the manifest could not be found."""

    def __init__(self, cid: str):
        super().__init__(f"block {cid} not found")
        self.cid = cid


@dataclass(frozen=True)
class ChunkRef:
    cid: str
    size: int

    @classmethod
    def of(cls, data: bytes) -> "ChunkRef":
        return cls(cid=compute_cid(data), size=len(data))


@dataclass(frozen=True)
class Manifest:
    name: str
    content_type: str
    size: int
    chunk_size: int
    chunks: tuple[ChunkRef, ...]

    def to_dict(self) -> dict:
        return {
            "version": MANIFEST_VERSION,
            "name": self.name,
            "content_type": self.content_type,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "chunks": [{"cid": c.cid, "size": c.size} for c in self.chunks],
        }

    def to_bytes(self) -> bytes:
        """Canonical serialization: the same manifest always gives the same bytes."""
        return json.dumps(
            self.to_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    @property
    def cid(self) -> str:
        return compute_cid(self.to_bytes())

    @classmethod
    def from_bytes(cls, raw: bytes) -> "Manifest":
        try:
            doc = json.loads(raw)
        except (ValueError, UnicodeDecodeError) as exc:
            raise ManifestError(f"manifest is not valid JSON: {exc}") from exc
        if not isinstance(doc, dict):
            raise ManifestError("manifest must be a JSON object")
        if doc.get("version") != MANIFEST_VERSION:
            raise ManifestError(f"unsupported manifest version {doc.get('version')!r}")
        try:
            name, content_type = doc["name"], doc["content_type"]
            size, chunk_size, chunks = doc["size"], doc["chunk_size"], doc["chunks"]
        except KeyError as exc:
            raise ManifestError(f"manifest field missing: {exc}") from exc
        if not isinstance(name, str) or not isinstance(content_type, str):
            raise ManifestError("name and content_type must be strings")
        if not _is_nonneg_int(size) or not _is_nonneg_int(chunk_size) or chunk_size == 0:
            raise ManifestError("size and chunk_size must be non-negative integers")
        if not isinstance(chunks, list):
            raise ManifestError("chunks must be a list")
        refs = []
        for item in chunks:
            if not isinstance(item, dict) or not is_valid_cid(item.get("cid")) \
                    or not _is_nonneg_int(item.get("size")):
                raise ManifestError(f"invalid chunk entry: {item!r}")
            refs.append(ChunkRef(item["cid"], item["size"]))
        if sum(r.size for r in refs) != size:
            raise ManifestError("sum of chunk sizes does not match file size")
        return cls(name=name, content_type=content_type, size=size,
                   chunk_size=chunk_size, chunks=tuple(refs))


def _is_nonneg_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def build_manifest(data: bytes, chunk_size: int, name: str = "file",
                   content_type: str = "application/octet-stream"
                   ) -> tuple[Manifest, dict[str, bytes]]:
    """Chunk data in memory; return the manifest and its blocks keyed by CID."""
    chunks = split_into_chunks(data, chunk_size)
    blocks = {compute_cid(c): c for c in chunks}
    manifest = Manifest(name=name, content_type=content_type, size=len(data),
                        chunk_size=chunk_size, chunks=tuple(ChunkRef.of(c) for c in chunks))
    return manifest, blocks


def assemble(manifest: Manifest, get_block: Callable[[str], Optional[bytes]]) -> Iterator[bytes]:
    """Yield the file's blocks in manifest order, checking each one's CID and size."""
    for ref in manifest.chunks:
        data = get_block(ref.cid)
        if data is None:
            raise MissingBlockError(ref.cid)
        if len(data) != ref.size:
            raise BlockIntegrityError(ref.cid, f"expected {ref.size} bytes, got {len(data)}")
        if compute_cid(data) != ref.cid:
            raise BlockIntegrityError(ref.cid, "content hash does not match CID")
        yield data


def assemble_bytes(manifest: Manifest, get_block: Callable[[str], Optional[bytes]]) -> bytes:
    return b"".join(assemble(manifest, get_block))
