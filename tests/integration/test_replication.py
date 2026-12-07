"""Integration scenario against the real docker compose stack.

Run from the project root:  pytest -m integration
The fixture builds and starts the stack itself (docker compose up --build --wait)
and stops it afterwards; data volumes are kept. INTEGRATION_KEEP_STACK=1 leaves it running.
"""
import os
import subprocess
import time
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
# host ports; the same variables override them in docker-compose.yml
NODE1, NODE2, NODE3, UPLOADER = (
    f"http://127.0.0.1:{os.getenv(var, default)}"
    for var, default in (("NODE1_PORT", "8001"), ("NODE2_PORT", "8002"),
                         ("NODE3_PORT", "8003"), ("UPLOADER_PORT", "8090"))
)
CHUNK = 256 * 1024
# trust_env=False: talk to the local stack directly, never through a system/env HTTP proxy
# (on Windows httpx picks up the system proxy, which may answer 502 for localhost).
HTTP = httpx.Client(trust_env=False)


def sh(*args: str, timeout: float = 600) -> str:
    print("$", " ".join(args))
    res = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed:\n{res.stdout}\n{res.stderr}")
    return res.stdout


def _compose_cmd() -> list[str]:
    """`docker compose` (v2 plugin), falling back to the standalone `docker-compose`."""
    ok = subprocess.run(["docker", "compose", "version"], capture_output=True).returncode == 0
    return ["docker", "compose"] if ok else ["docker-compose"]


COMPOSE = _compose_cmd()


def compose(*args: str) -> str:
    return sh(*COMPOSE, *args)


def wait_for(predicate, timeout: float = 60, what: str = "condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except httpx.HTTPError as exc:
            last = exc
        time.sleep(1)
    raise AssertionError(f"timed out waiting for {what} (last error: {last})")


def healthy(url: str) -> bool:
    return HTTP.get(f"{url}/health", timeout=2).status_code == 200


def pinned(node: str, cid: str) -> bool:
    return HTTP.get(f"{node}/files/{cid}/status", timeout=5).json()["pinned"]


def download(node: str, cid: str) -> bytes:
    r = HTTP.get(f"{node}/files/{cid}", timeout=60)
    r.raise_for_status()
    return r.content


@pytest.fixture(scope="module")
def stack():
    # node 3 must start later than the others: remove it if a previous run left it up
    compose("--profile", "extra", "rm", "--stop", "--force", "ipfs-node-3")
    compose("up", "-d", "--build", "--wait")
    for url in (NODE1, NODE2, UPLOADER):
        wait_for(lambda: healthy(url), what=f"{url} health")
    yield
    if os.getenv("INTEGRATION_KEEP_STACK") != "1":
        compose("--profile", "extra", "down")


@pytest.fixture(scope="module")
def files(stack):
    """A random multi-chunk file uploaded to node 1, and an image the uploader made."""
    data = os.urandom(3 * CHUNK + 12345)
    r = HTTP.put(f"{NODE1}/files", files={"file": ("random.bin", data)}, timeout=60)
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["chunks"] == 4

    r = HTTP.post(f"{UPLOADER}/generate", params={"width": 800, "height": 600}, timeout=120)
    assert r.status_code == 201, r.text
    image = r.json()
    assert image["node"] == "http://ipfs-node-1:8000"
    return {"random": (body["cid"], data), "image": (image["cid"], image["sha256"])}


def test_file_survives_node1_stop(files):
    import hashlib

    random_cid, data = files["random"]
    image_cid, image_sha = files["image"]
    for cid in (random_cid, image_cid):
        wait_for(lambda: pinned(NODE2, cid), timeout=30, what=f"{cid} on node 2")

    sh("docker", "stop", "ipfs-node-1")
    try:
        with pytest.raises(httpx.HTTPError):
            HTTP.get(f"{NODE1}/health", timeout=2)  # node 1 really is down
        assert download(NODE2, random_cid) == data
        assert hashlib.sha256(download(NODE2, image_cid)).hexdigest() == image_sha
    finally:
        sh("docker", "start", "ipfs-node-1")
        wait_for(lambda: healthy(NODE1), what="node 1 back")


def test_data_survives_container_recreation(files):
    random_cid, data = files["random"]
    # throw away node 2's container (not its database volume) and start a fresh one
    compose("up", "-d", "--force-recreate", "--wait", "ipfs-node-2")
    wait_for(lambda: healthy(NODE2), what="node 2 back")
    assert pinned(NODE2, random_cid)
    assert download(NODE2, random_cid) == data


def test_new_replica_is_discovered_and_synced(files):
    random_cid, data = files["random"]
    image_cid, _ = files["image"]
    compose("--profile", "extra", "up", "-d", "--wait", "ipfs-node-3")
    wait_for(lambda: healthy(NODE3), what="node 3 health")

    def peer_urls(node):
        return {p["url"] for p in HTTP.get(f"{node}/peers", timeout=5).json()["peers"]}

    # node 3 was configured with node 1 only; gossip must connect everybody
    wait_for(lambda: "http://ipfs-node-3:8000" in peer_urls(NODE1), what="node 1 knows node 3")
    wait_for(lambda: "http://ipfs-node-3:8000" in peer_urls(NODE2), what="node 2 knows node 3")
    wait_for(lambda: "http://ipfs-node-2:8000" in peer_urls(NODE3), what="node 3 knows node 2")

    # and the background sync copies existing files onto it
    for cid in (random_cid, image_cid):
        wait_for(lambda: pinned(NODE3, cid), timeout=60, what=f"{cid} synced to node 3")

    # new uploads to node 2 are pushed to node 3 directly
    fresh = os.urandom(1000)
    body = HTTP.put(f"{NODE2}/files", files={"file": ("fresh.bin", fresh)}, timeout=60).json()
    assert {"peer": "http://ipfs-node-3:8000", "ok": True, "error": None} in body["replicas"]

    sh("docker", "stop", "ipfs-node-1", "ipfs-node-2")
    try:
        assert download(NODE3, random_cid) == data
        assert download(NODE3, body["cid"]) == fresh
    finally:
        sh("docker", "start", "ipfs-node-1", "ipfs-node-2")
        wait_for(lambda: healthy(NODE1) and healthy(NODE2), what="nodes 1 and 2 back")
