"""Content identifiers (CID).

A CID is the lowercase hex SHA-256 digest of the bytes it addresses: a block's
bytes for a block, the canonical JSON bytes for a manifest.
"""
import hashlib
import re

CID_PATTERN = r"^[0-9a-f]{64}$"
_CID_RE = re.compile(CID_PATTERN)


def compute_cid(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def is_valid_cid(value: str) -> bool:
    return isinstance(value, str) and _CID_RE.fullmatch(value) is not None


def verify_cid(cid: str, data: bytes) -> bool:
    return compute_cid(data) == cid
