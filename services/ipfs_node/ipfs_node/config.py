import os
import socket
from dataclasses import dataclass, field
from typing import Optional

from .chunker import DEFAULT_CHUNK_SIZE


def normalize_url(url: str) -> str:
    return url.strip().rstrip("/")


def split_urls(value: str) -> list[str]:
    parts = value.replace(";", ",").replace(" ", ",").split(",")
    return [normalize_url(p) for p in parts if p.strip()]


@dataclass
class Settings:
    self_url: str = "http://localhost:8000"
    bootstrap_peers: list[str] = field(default_factory=list)
    database_url: Optional[str] = None
    chunk_size: int = DEFAULT_CHUNK_SIZE
    sync_interval: float = 5.0
    peer_timeout: float = 10.0
    peer_prune_after: float = 300.0
    enable_background: bool = True

    @classmethod
    def from_env(cls) -> "Settings":
        port = os.getenv("PORT", "8000")
        return cls(
            self_url=normalize_url(os.getenv("IPFS_SELF_URL")
                                   or f"http://{socket.gethostname()}:{port}"),
            bootstrap_peers=split_urls(os.getenv("IPFS_PEER", "")),
            database_url=os.getenv("DATABASE_URL") or None,
            chunk_size=int(os.getenv("IPFS_CHUNK_SIZE", DEFAULT_CHUNK_SIZE)),
            sync_interval=float(os.getenv("IPFS_SYNC_INTERVAL", "5")),
            peer_timeout=float(os.getenv("IPFS_PEER_TIMEOUT", "10")),
            peer_prune_after=float(os.getenv("IPFS_PEER_PRUNE_AFTER", "300")),
            enable_background=os.getenv("IPFS_BACKGROUND", "1") not in ("0", "false", "no"),
        )
