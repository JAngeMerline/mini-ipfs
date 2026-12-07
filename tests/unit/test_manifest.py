import json
import os

import pytest

from ipfs_node.cid import compute_cid
from ipfs_node.manifest import (BlockIntegrityError, Manifest, ManifestError, MissingBlockError,
                                assemble_bytes, build_manifest)


def test_manifest_lists_chunk_cids_in_order():
    data = b"AAAABBBBCC"
    manifest, blocks = build_manifest(data, 4, name="f.bin")
    assert [c.cid for c in manifest.chunks] == [compute_cid(b"AAAA"), compute_cid(b"BBBB"),
                                                compute_cid(b"CC")]
    assert [c.size for c in manifest.chunks] == [4, 4, 2]
    assert manifest.size == 10
    assert set(blocks) == {c.cid for c in manifest.chunks}


def test_manifest_cid_is_hash_of_its_bytes_and_stable():
    data = os.urandom(5000)
    m1, _ = build_manifest(data, 1024, name="a")
    m2, _ = build_manifest(data, 1024, name="a")
    assert m1.cid == m2.cid == compute_cid(m1.to_bytes())


def test_one_byte_change_changes_manifest_cid():
    data = bytearray(os.urandom(5000))
    before, _ = build_manifest(bytes(data), 1024)
    data[4000] ^= 0xFF
    after, _ = build_manifest(bytes(data), 1024)
    assert before.cid != after.cid
    # only the chunk containing the changed byte gets a new CID
    changed = [i for i, (a, b) in enumerate(zip(before.chunks, after.chunks)) if a != b]
    assert changed == [3]


def test_roundtrip_through_bytes():
    manifest, _ = build_manifest(os.urandom(3000), 1000, name="фото.png", content_type="image/png")
    raw = manifest.to_bytes()
    parsed = Manifest.from_bytes(raw)
    assert parsed == manifest
    assert parsed.to_bytes() == raw


def test_assemble_restores_file():
    data = os.urandom(10_001)
    manifest, blocks = build_manifest(data, 1000)
    assert assemble_bytes(manifest, blocks.get) == data


def test_assemble_repeated_chunks():
    data = b"ab" * 4096  # all chunks identical -> one block, referenced many times
    manifest, blocks = build_manifest(data, 512)
    assert len(blocks) == 1
    assert assemble_bytes(manifest, blocks.get) == data


def test_assemble_empty_file():
    manifest, blocks = build_manifest(b"", 1000)
    assert manifest.chunks == ()
    assert assemble_bytes(manifest, blocks.get) == b""


def test_assemble_missing_block():
    manifest, blocks = build_manifest(os.urandom(3000), 1000)
    del blocks[manifest.chunks[1].cid]
    with pytest.raises(MissingBlockError) as err:
        assemble_bytes(manifest, blocks.get)
    assert err.value.cid == manifest.chunks[1].cid


def test_assemble_rejects_tampered_block():
    manifest, blocks = build_manifest(os.urandom(3000), 1000)
    cid = manifest.chunks[0].cid
    blocks[cid] = bytes([blocks[cid][0] ^ 1]) + blocks[cid][1:]
    with pytest.raises(BlockIntegrityError):
        assemble_bytes(manifest, blocks.get)


@pytest.mark.parametrize("doc", [
    "not json",
    "[]",
    json.dumps({"version": 2}),
    json.dumps({"version": 1, "name": "x", "content_type": "t", "size": 1, "chunk_size": 4,
                "chunks": [{"cid": "zz", "size": 1}]}),
    json.dumps({"version": 1, "name": "x", "content_type": "t", "size": 5, "chunk_size": 4,
                "chunks": [{"cid": "a" * 64, "size": 1}]}),
])
def test_invalid_manifests_are_rejected(doc):
    with pytest.raises(ManifestError):
        Manifest.from_bytes(doc.encode())
