"""HTTP API of the uploader. Run with: uvicorn uploader.main:create_app --factory"""
import hashlib
import logging
import os
import secrets
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel

from .generator import generate_png

log = logging.getLogger("uploader")


class UploadRecord(BaseModel):
    cid: str
    filename: str
    size: int
    sha256: str
    node: str
    params: dict
    replicas: list[dict]
    uploaded_at: str


DESCRIPTION = """
Генерирует картинку (фрактал Жюлиа по seed) и загружает её на ipfs-node
через `PUT /files`. Возвращает CID, по которому файл можно скачать с любой ноды.
"""


def create_app(node_url: Optional[str] = None, http_client: Optional[httpx.Client] = None,
               upload_on_start: Optional[bool] = None) -> FastAPI:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    node_url = (node_url or os.getenv("IPFS_NODE_URL", "http://localhost:8000")).rstrip("/")
    if upload_on_start is None:
        upload_on_start = os.getenv("UPLOAD_ON_START", "0") in ("1", "true", "yes")
    http = http_client or httpx.Client(timeout=60, trust_env=False)  # no proxy to the node
    history: list[UploadRecord] = []
    lock = threading.Lock()

    def generate_and_upload(seed: Optional[int], width: int, height: int,
                            target: Optional[str]) -> UploadRecord:
        seed = seed if seed is not None else secrets.randbelow(2**31)
        data, params = generate_png(seed, width, height)
        filename = f"julia-{seed}-{width}x{height}.png"
        target = (target or node_url).rstrip("/")
        r = http.put(f"{target}/files", files={"file": (filename, data, "image/png")})
        r.raise_for_status()
        body = r.json()
        record = UploadRecord(cid=body["cid"], filename=filename, size=len(data),
                              sha256=hashlib.sha256(data).hexdigest(), node=target,
                              params=params, replicas=body.get("replicas", []),
                              uploaded_at=datetime.now(timezone.utc).isoformat())
        with lock:
            history.append(record)
        log.info("uploaded %s to %s -> CID %s", filename, target, record.cid)
        return record

    def upload_at_startup():
        for attempt in range(30):
            try:
                generate_and_upload(None, 640, 480, None)
                return
            except httpx.HTTPError as exc:
                log.info("node not ready (%s), retry %d", exc, attempt + 1)
                time.sleep(2)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if upload_on_start:
            threading.Thread(target=upload_at_startup, daemon=True).start()
        yield
        http.close()

    app = FastAPI(title="uploader", version="1.0.0", description=DESCRIPTION,
                  lifespan=lifespan)

    @app.post("/generate", response_model=UploadRecord, status_code=201, tags=["uploader"],
              summary="Generate a fractal PNG and upload it to an ipfs-node")
    def generate(seed: Optional[int] = Query(None, ge=0, description="Random if omitted"),
                 width: int = Query(640, ge=16, le=4096),
                 height: int = Query(480, ge=16, le=4096),
                 node: Optional[str] = Query(None, description=f"Node URL (default {node_url})")):
        try:
            return generate_and_upload(seed, width, height, node)
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"ipfs-node upload failed: {exc}")

    @app.get("/preview", tags=["uploader"], summary="Generate the PNG without uploading it",
             responses={200: {"content": {"image/png": {}}}})
    def preview(seed: int = Query(42, ge=0), width: int = Query(640, ge=16, le=4096),
                height: int = Query(480, ge=16, le=4096)):
        data, _ = generate_png(seed, width, height)
        return Response(data, media_type="image/png")

    @app.get("/uploads", response_model=list[UploadRecord], tags=["uploader"],
             summary="Uploads made since this service started")
    def uploads():
        with lock:
            return list(history)

    @app.get("/health", tags=["service"])
    def health():
        return {"status": "ok", "node": node_url}

    return app
