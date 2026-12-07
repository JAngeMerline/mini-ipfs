"""Block, manifest and peer storage.

A manifest is stored only once all of its blocks are stored, so a manifest
present in storage means the node holds the whole file ("pinned").
"""
import logging
import threading
import time
from abc import ABC, abstractmethod
from typing import Iterable, Optional

log = logging.getLogger(__name__)


class Storage(ABC):
    @abstractmethod
    def get_block(self, cid: str) -> Optional[bytes]: ...

    @abstractmethod
    def put_block(self, cid: str, data: bytes) -> None: ...

    @abstractmethod
    def existing_blocks(self, cids: Iterable[str]) -> set[str]: ...

    @abstractmethod
    def get_manifest(self, cid: str) -> Optional[bytes]: ...

    @abstractmethod
    def put_manifest(self, cid: str, raw: bytes, name: str, size: int) -> None: ...

    @abstractmethod
    def list_manifests(self) -> list[str]: ...

    @abstractmethod
    def save_peer(self, url: str) -> None: ...

    @abstractmethod
    def delete_peer(self, url: str) -> None: ...

    @abstractmethod
    def load_peers(self) -> list[str]: ...

    def has_block(self, cid: str) -> bool:
        return bool(self.existing_blocks([cid]))

    def has_manifest(self, cid: str) -> bool:
        return self.get_manifest(cid) is not None

    def close(self) -> None:
        pass


class MemoryStorage(Storage):
    """Non-persistent storage, used by tests and when DATABASE_URL is not set."""

    def __init__(self):
        self._lock = threading.Lock()
        self.blocks: dict[str, bytes] = {}
        self.manifests: dict[str, bytes] = {}
        self.peers: set[str] = set()

    def get_block(self, cid):
        with self._lock:
            return self.blocks.get(cid)

    def put_block(self, cid, data):
        with self._lock:
            self.blocks.setdefault(cid, bytes(data))

    def existing_blocks(self, cids):
        with self._lock:
            return {c for c in cids if c in self.blocks}

    def get_manifest(self, cid):
        with self._lock:
            return self.manifests.get(cid)

    def put_manifest(self, cid, raw, name, size):
        with self._lock:
            self.manifests.setdefault(cid, bytes(raw))

    def list_manifests(self):
        with self._lock:
            return list(self.manifests)

    def save_peer(self, url):
        with self._lock:
            self.peers.add(url)

    def delete_peer(self, url):
        with self._lock:
            self.peers.discard(url)

    def load_peers(self):
        with self._lock:
            return sorted(self.peers)


SCHEMA = """
CREATE TABLE IF NOT EXISTS blocks (
    cid        TEXT PRIMARY KEY,
    data       BYTEA NOT NULL,
    size       INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS manifests (
    cid        TEXT PRIMARY KEY,
    raw        BYTEA NOT NULL,
    body       JSONB NOT NULL,
    name       TEXT NOT NULL,
    size       BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS peers (
    url        TEXT PRIMARY KEY,
    last_seen  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


class PostgresStorage(Storage):
    def __init__(self, dsn: str, connect_timeout: float = 60.0):
        from psycopg_pool import ConnectionPool

        self._pool = ConnectionPool(dsn, min_size=1, max_size=10, open=False,
                                    kwargs={"autocommit": True})
        deadline = time.monotonic() + connect_timeout
        while True:
            try:
                self._pool.open(wait=True, timeout=5)
                break
            except Exception as exc:  # database still starting
                if time.monotonic() > deadline:
                    raise
                log.warning("waiting for postgres: %s", exc)
                time.sleep(1)
        with self._pool.connection() as conn:
            conn.execute(SCHEMA)

    def _one(self, sql, params):
        with self._pool.connection() as conn:
            return conn.execute(sql, params).fetchone()

    def _all(self, sql, params=()):
        with self._pool.connection() as conn:
            return conn.execute(sql, params).fetchall()

    def _exec(self, sql, params):
        with self._pool.connection() as conn:
            conn.execute(sql, params)

    def get_block(self, cid):
        row = self._one("SELECT data FROM blocks WHERE cid = %s", (cid,))
        return bytes(row[0]) if row else None

    def put_block(self, cid, data):
        self._exec("INSERT INTO blocks (cid, data, size) VALUES (%s, %s, %s) "
                   "ON CONFLICT (cid) DO NOTHING", (cid, bytes(data), len(data)))

    def existing_blocks(self, cids):
        cids = list(cids)
        if not cids:
            return set()
        return {r[0] for r in self._all("SELECT cid FROM blocks WHERE cid = ANY(%s)", (cids,))}

    def get_manifest(self, cid):
        row = self._one("SELECT raw FROM manifests WHERE cid = %s", (cid,))
        return bytes(row[0]) if row else None

    def put_manifest(self, cid, raw, name, size):
        self._exec("INSERT INTO manifests (cid, raw, body, name, size) "
                   "VALUES (%s, %s, %s::jsonb, %s, %s) ON CONFLICT (cid) DO NOTHING",
                   (cid, bytes(raw), raw.decode("utf-8"), name, size))

    def list_manifests(self):
        return [r[0] for r in self._all("SELECT cid FROM manifests ORDER BY created_at, cid")]

    def save_peer(self, url):
        self._exec("INSERT INTO peers (url) VALUES (%s) "
                   "ON CONFLICT (url) DO UPDATE SET last_seen = now()", (url,))

    def delete_peer(self, url):
        self._exec("DELETE FROM peers WHERE url = %s", (url,))

    def load_peers(self):
        return [r[0] for r in self._all("SELECT url FROM peers ORDER BY url")]

    def close(self):
        self._pool.close()
