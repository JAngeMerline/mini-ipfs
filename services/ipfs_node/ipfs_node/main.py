"""HTTP API of an ipfs-node. Run with: uvicorn ipfs_node.main:create_app --factory"""
import logging
from contextlib import asynccontextmanager
from typing import Optional
from urllib.parse import quote

import httpx
from fastapi import FastAPI, File, Header, HTTPException, Path, Query, Request, UploadFile
from fastapi.responses import Response, StreamingResponse
from pydantic import BaseModel, Field

from .cid import CID_PATTERN
from .config import Settings
from .manifest import BlockIntegrityError, ManifestError, MissingBlockError
from .peers import LOCAL_ONLY_HEADER, PeerClient, PeerRegistry
from .service import BackgroundSync, ManifestNotFound, NodeService
from .storage import MemoryStorage, PostgresStorage, Storage

log = logging.getLogger("ipfs_node")

CidPath = Path(..., pattern=CID_PATTERN, description="SHA-256 hex CID (64 chars)")
LocalOnly = Header(False, alias=LOCAL_ONLY_HEADER,
                   description="If true, answer only from local storage (used between nodes).")


class ReplicaResult(BaseModel):
    peer: str
    ok: bool
    error: Optional[str] = None


class UploadResponse(BaseModel):
    cid: str = Field(description="CID of the file's manifest: the file's address")
    name: str
    content_type: str
    size: int
    chunk_size: int
    chunks: int
    replicas: list[ReplicaResult]


class ManifestList(BaseModel):
    cids: list[str]


class FileStatus(BaseModel):
    cid: str
    pinned: bool = Field(description="The whole file is stored on this node")
    blocks_total: Optional[int]
    blocks_local: Optional[int]


class ReplicateRequest(BaseModel):
    cid: str = Field(pattern=CID_PATTERN)
    source: Optional[str] = Field(None, description="Node that has the file; asked first")


class ReplicateResponse(BaseModel):
    cid: str
    pinned: bool


class AnnounceRequest(BaseModel):
    url: str = Field(description="Base URL of the announcing node")
    peers: list[str] = Field(default_factory=list, description="Peers it knows")


class AnnounceResponse(BaseModel):
    peers: list[str] = Field(description="This node and the peers it knows")


class PeerInfo(BaseModel):
    url: str
    alive: bool
    bootstrap: bool
    failures: int
    last_seen: Optional[float]


class PeersResponse(BaseModel):
    self_url: str
    peers: list[PeerInfo]


DESCRIPTION = """
Узел упрощённого IPFS. Файл режется на чанки, адрес каждого чанка (CID) —
SHA-256 его содержимого; манифест (JSON со списком CID чанков) тоже адресуется
по SHA-256 своих байтов, и этот CID — адрес файла.

Если блока или манифеста нет локально, узел запрашивает его у пиров
(`IPFS_PEER` + найденные через gossip), проверяет хэш и сохраняет у себя.
"""


def _content_disposition(name: str) -> str:
    ascii_name = name.encode("ascii", "replace").decode().replace('"', "_")
    return f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{quote(name)}"


def create_app(settings: Optional[Settings] = None, storage: Optional[Storage] = None,
               http_client: Optional[httpx.Client] = None) -> FastAPI:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = settings or Settings.from_env()
    if storage is None:
        if settings.database_url:
            storage = PostgresStorage(settings.database_url)
        else:
            log.warning("DATABASE_URL is not set: using in-memory storage (not persistent)")
            storage = MemoryStorage()
    registry = PeerRegistry(settings.self_url, settings.bootstrap_peers, storage,
                            prune_after=settings.peer_prune_after)
    client = PeerClient(http_client, timeout=settings.peer_timeout)
    service = NodeService(storage, registry, client, settings.chunk_size, settings.self_url)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        sync = None
        if settings.enable_background:
            sync = BackgroundSync(service, settings.sync_interval)
            sync.start()
        log.info("node %s started, peers: %s", settings.self_url, registry.urls())
        yield
        if sync:
            sync.stop()
        client.close()
        storage.close()

    app = FastAPI(title="ipfs-node", version="1.0.0", description=DESCRIPTION,
                  lifespan=lifespan)
    app.state.service = service
    app.state.settings = settings

    @app.put("/files", status_code=201, response_model=UploadResponse, tags=["files"],
             summary="Upload a file (multipart): chunk it, store it, return its CID")
    def upload_file(file: UploadFile = File(...),
                    replicate: bool = Query(True, description="Push to peers right away")):
        name = file.filename or "file"
        content_type = file.content_type or "application/octet-stream"
        cid, manifest = service.add_file(file.file, name, content_type)
        replicas = service.replicate_to_peers(cid) if replicate else []
        return UploadResponse(cid=cid, name=name, content_type=content_type,
                              size=manifest.size, chunk_size=manifest.chunk_size,
                              chunks=len(manifest.chunks), replicas=replicas)

    @app.get("/files/{cid}", tags=["files"],
             summary="Download a file: manifest + chunks (own or from peers), joined",
             responses={200: {"content": {"application/octet-stream": {}}},
                        404: {"description": "Unknown CID"},
                        502: {"description": "Some blocks are unavailable"}})
    def download_file(cid: str = CidPath):
        try:
            manifest = service.ensure_local(cid)
        except ManifestNotFound as exc:
            raise HTTPException(404, str(exc))
        except (MissingBlockError, ManifestError) as exc:
            raise HTTPException(502, str(exc))
        headers = {"Content-Length": str(manifest.size),
                   "Content-Disposition": _content_disposition(manifest.name),
                   "X-IPFS-CID": cid}
        return StreamingResponse(service.iter_file(manifest),
                                 media_type=manifest.content_type, headers=headers)

    @app.get("/files/{cid}/status", response_model=FileStatus, tags=["files"],
             summary="Is the whole file stored on this node? (local check only)")
    def file_status(cid: str = CidPath):
        return service.status(cid)

    @app.get("/manifests", response_model=ManifestList, tags=["manifests"],
             summary="CIDs of the files fully stored on this node")
    def list_manifests():
        return ManifestList(cids=service.storage.list_manifests())

    @app.get("/manifests/{cid}", tags=["manifests"], summary="The manifest itself (JSON)",
             responses={200: {"content": {"application/json": {}}},
                        404: {"description": "Unknown CID"}})
    def get_manifest(cid: str = CidPath, local_only: bool = LocalOnly):
        try:
            raw = service.get_manifest_bytes(cid, local_only=local_only)
        except ManifestError as exc:
            raise HTTPException(502, str(exc))
        if raw is None:
            raise HTTPException(404, f"manifest {cid} not found")
        return Response(raw, media_type="application/json")

    @app.get("/blocks/{cid}", tags=["blocks"], summary="One block (raw bytes)",
             responses={200: {"content": {"application/octet-stream": {}}},
                        404: {"description": "Unknown CID"}})
    def get_block(cid: str = CidPath, local_only: bool = LocalOnly):
        data = service.get_block(cid, local_only=local_only)
        if data is None:
            raise HTTPException(404, f"block {cid} not found")
        return Response(data, media_type="application/octet-stream")

    @app.post("/replicate", response_model=ReplicateResponse, tags=["replication"],
              summary="Pull a whole file from peers and store it here")
    def replicate(req: ReplicateRequest):
        if req.source:
            service.registry.add(req.source)
        try:
            service.ensure_local(req.cid, prefer=req.source)
        except ManifestNotFound as exc:
            raise HTTPException(404, str(exc))
        except (MissingBlockError, ManifestError, BlockIntegrityError) as exc:
            raise HTTPException(502, str(exc))
        return ReplicateResponse(cid=req.cid, pinned=True)

    @app.get("/peers", response_model=PeersResponse, tags=["peers"], summary="Known peers")
    def list_peers():
        return PeersResponse(self_url=settings.self_url, peers=registry.snapshot())

    @app.post("/peers/announce", response_model=AnnounceResponse, tags=["peers"],
              summary="A node introduces itself; the answer lists the peers this node knows")
    def announce(req: AnnounceRequest):
        return AnnounceResponse(peers=service.handle_announce(req.url, req.peers))

    @app.get("/health", tags=["service"])
    def health():
        return {"status": "ok", "self_url": settings.self_url}

    return app
