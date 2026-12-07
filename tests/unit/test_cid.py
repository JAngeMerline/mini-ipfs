import hashlib

from ipfs_node.cid import compute_cid, is_valid_cid, verify_cid


def test_cid_is_sha256_hex():
    assert compute_cid(b"hello") == hashlib.sha256(b"hello").hexdigest()
    assert is_valid_cid(compute_cid(b"hello"))


def test_cid_is_deterministic():
    assert compute_cid(b"same bytes") == compute_cid(b"same bytes")


def test_one_byte_change_changes_cid():
    data = bytearray(b"x" * 1000)
    original = compute_cid(bytes(data))
    data[500] ^= 1
    assert compute_cid(bytes(data)) != original


def test_empty_data_has_a_cid():
    assert compute_cid(b"") == hashlib.sha256(b"").hexdigest()


def test_verify_cid():
    cid = compute_cid(b"abc")
    assert verify_cid(cid, b"abc")
    assert not verify_cid(cid, b"abd")


def test_is_valid_cid_rejects_bad_values():
    assert not is_valid_cid("")
    assert not is_valid_cid("A" * 64)          # uppercase
    assert not is_valid_cid("a" * 63)
    assert not is_valid_cid("../etc/passwd")
    assert not is_valid_cid(None)
