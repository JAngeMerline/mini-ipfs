import hashlib
import io

import httpx
from fastapi.testclient import TestClient
from PIL import Image

from uploader.generator import generate_png
from uploader.main import create_app


def test_generated_png_is_valid_and_reproducible():
    data, params = generate_png(seed=7, width=64, height=48)
    img = Image.open(io.BytesIO(data))
    assert img.format == "PNG" and img.size == (64, 48)
    assert generate_png(seed=7, width=64, height=48)[0] == data
    assert generate_png(seed=8, width=64, height=48)[0] != data
    assert params["seed"] == 7


def test_generate_uploads_to_node():
    received = {}

    def fake_node(request: httpx.Request) -> httpx.Response:
        assert request.method == "PUT" and request.url.path == "/files"
        received["body"] = request.read()
        return httpx.Response(201, json={"cid": "c" * 64, "replicas": []})

    app = create_app(node_url="http://node", upload_on_start=False,
                     http_client=httpx.Client(transport=httpx.MockTransport(fake_node)))
    client = TestClient(app)
    r = client.post("/generate", params={"seed": 3, "width": 32, "height": 32})
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["cid"] == "c" * 64
    png, _ = generate_png(3, 32, 32)
    assert body["sha256"] == hashlib.sha256(png).hexdigest()
    assert png in received["body"]  # the PNG went inside the multipart body
    assert client.get("/uploads").json()[0]["cid"] == "c" * 64


def test_generate_reports_node_failure():
    app = create_app(node_url="http://node", upload_on_start=False,
                     http_client=httpx.Client(transport=httpx.MockTransport(
                         lambda req: httpx.Response(500))))
    assert TestClient(app).post("/generate", params={"width": 16, "height": 16}).status_code == 502
