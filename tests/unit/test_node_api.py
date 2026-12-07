"""API and replication tests on in-process nodes (no Docker, no Postgres).

Nodes talk to each other through RoutingTransport, which sends a request for
http://<name>/... to that node's app; a "stopped" node is removed from it.
"""
import os

import httpx
import pytest
from fastapi.testclient import TestClient

from ipfs_node.cid import compute_cid
from ipfs_node.config import Settings
from ipfs_node.main import create_app
from ipfs_node.storage import MemoryStorage

CHUNK = 1024


class RoutingTransport(httpx.BaseTransport):
    def __init__(self):
        self.nodes: dict[str, TestClient] = {}

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        node = self.nodes.get(request.url.host)
        if node is None:
            raise httpx.ConnectError(f"{request.url.host} is down", request=request)
        r = node.request(request.method, str(request.url), headers=request.headers,
                         content=request.read())
        return httpx.Response(r.status_code, headers=r.headers, content=r.content)


class Cluster:
    def __init__(self):
        self.router = RoutingTransport()
        self.storages: dict[str, MemoryStorage] = {}
        self.apps = {}

    def add(self, name: str, peers: list[str]) -> TestClient:
        settings = Settings(self_url=f"http://{name}",
                            bootstrap_peers=[f"http://{p}" for p in peers],
                            chunk_size=CHUNK, enable_background=False)
        self.storages[name] = MemoryStorage()
        app = create_app(settings, storage=self.storages[name],
                         http_client=httpx.Client(transport=self.router))
        self.apps[name] = app
        client = TestClient(app)
        self.router.nodes[name] = client
        return client

    def stop(self, name: str):
        self.router.nodes.pop(name)

    def service(self, name: str):
        return self.apps[name].state.service


@pytest.fixture
def cluster():
    return Cluster()


def upload(client, data, name="data.bin", replicate=True):
    r = client.put("/files", params={"replicate": replicate},
                   files={"file": (name, data, "application/octet-stream")})
    assert r.status_code == 201, r.text
    return r.json()


def test_upload_and_download(cluster):
    a = cluster.add("a", [])
    data = os.urandom(5 * CHUNK + 17)
    body = upload(a, data)
    assert body["size"] == len(data)
    assert body["chunks"] == 6

    r = a.get(f"/files/{body['cid']}")
    assert r.status_code == 200
    assert r.content == data
    assert "data.bin" in r.headers["content-disposition"]


def test_manifest_and_blocks_endpoints(cluster):
    a = cluster.add("a", [])
    data = os.urandom(2 * CHUNK + 5)
    cid = upload(a, data)["cid"]

    r = a.get(f"/manifests/{cid}")
    assert r.status_code == 200
    assert compute_cid(r.content) == cid  # the manifest is addressed by its own hash
    manifest = r.json()
    assert [c["size"] for c in manifest["chunks"]] == [CHUNK, CHUNK, 5]

    joined = b"".join(a.get(f"/blocks/{c['cid']}").content for c in manifest["chunks"])
    assert joined == data
    assert a.get("/manifests").json() == {"cids": [cid]}


def test_unknown_and_invalid_cids(cluster):
    a = cluster.add("a", [])
    unknown = compute_cid(b"nobody has this")
    assert a.get(f"/files/{unknown}").status_code == 404
    assert a.get(f"/manifests/{unknown}").status_code == 404
    assert a.get(f"/blocks/{unknown}").status_code == 404
    assert a.get("/files/not-a-cid").status_code == 422


def test_same_content_same_cid(cluster):
    a = cluster.add("a", [])
    data = os.urandom(3000)
    assert upload(a, data)["cid"] == upload(a, data)["cid"]


def test_upload_replicates_to_peer_which_serves_after_origin_stops(cluster):
    a = cluster.add("a", ["b"])
    b = cluster.add("b", ["a"])
    data = os.urandom(7 * CHUNK + 3)
    body = upload(a, data)
    assert body["replicas"] == [{"peer": "http://b", "ok": True, "error": None}]
    assert b.get(f"/files/{body['cid']}/status").json()["pinned"] is True

    cluster.stop("a")
    r = b.get(f"/files/{body['cid']}")
    assert r.status_code == 200
    assert r.content == data


def test_missing_data_is_fetched_from_peer_and_kept(cluster):
    a = cluster.add("a", ["b"])
    b = cluster.add("b", ["a"])
    data = os.urandom(3 * CHUNK)
    cid = upload(a, data, replicate=False)["cid"]
    assert b.get(f"/files/{cid}/status").json()["pinned"] is False

    # a single block on demand
    first_block = a.get(f"/manifests/{cid}").json()["chunks"][0]["cid"]
    assert b.get(f"/blocks/{first_block}").status_code == 200
    assert cluster.storages["b"].get_block(first_block) is not None

    # the whole file on demand; afterwards b no longer needs a
    assert b.get(f"/files/{cid}").content == data
    cluster.stop("a")
    assert b.get(f"/files/{cid}").content == data


def test_local_only_header_does_not_forward(cluster):
    a = cluster.add("a", ["b"])
    b = cluster.add("b", ["a"])
    cid = upload(a, os.urandom(100), replicate=False)["cid"]
    assert b.get(f"/manifests/{cid}", headers={"X-IPFS-Local-Only": "1"}).status_code == 404
    assert b.get(f"/manifests/{cid}").status_code == 200


def test_upload_succeeds_when_peer_is_down(cluster):
    a = cluster.add("a", ["b"])  # b never started
    body = upload(a, os.urandom(100))
    assert body["replicas"][0]["ok"] is False
    assert a.get(f"/files/{body['cid']}").status_code == 200


def test_new_replica_is_discovered_and_synced(cluster):
    a = cluster.add("a", ["b"])
    b = cluster.add("b", ["a"])
    data = os.urandom(4 * CHUNK)
    cid = upload(a, data)["cid"]

    c = cluster.add("c", ["a"])  # knows only a
    cluster.service("c").gossip()  # c announces itself to a, learns b from a's answer
    assert "http://c" in [p["url"] for p in a.get("/peers").json()["peers"]]
    assert {p["url"] for p in c.get("/peers").json()["peers"]} == {"http://a", "http://b"}

    cluster.service("b").gossip()  # b learns c from a
    assert "http://c" in [p["url"] for p in b.get("/peers").json()["peers"]]

    assert cluster.service("c").sync_from_peers() == 1
    assert cluster.storages["c"].get_manifest(cid) is not None  # c holds the whole file

    # new uploads to b are now pushed to c as well, even with a down
    cluster.stop("a")
    new = upload(b, os.urandom(10))
    assert {r["peer"] for r in new["replicas"] if r["ok"]} == {"http://c"}
    cluster.stop("b")
    assert c.get(f"/files/{cid}").content == data
    assert c.get(f"/files/{new['cid']}").status_code == 200


def test_peer_sending_corrupt_block_is_ignored(cluster):
    a = cluster.add("a", ["b"])
    b = cluster.add("b", ["a"])
    cid = upload(a, os.urandom(2 * CHUNK), replicate=False)["cid"]
    block = a.get(f"/manifests/{cid}").json()["chunks"][0]["cid"]
    storage = cluster.storages["a"]
    storage.blocks[block] = b"corrupted"
    assert b.get(f"/blocks/{block}").status_code == 404
    assert cluster.storages["b"].get_block(block) is None
