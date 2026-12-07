import io
import os

import pytest

from ipfs_node.chunker import iter_chunks, split_into_chunks


def test_exact_multiple():
    chunks = split_into_chunks(b"a" * 12, 4)
    assert chunks == [b"aaaa"] * 3


def test_last_chunk_shorter():
    chunks = split_into_chunks(b"0123456789", 4)
    assert chunks == [b"0123", b"4567", b"89"]


def test_smaller_than_one_chunk():
    assert split_into_chunks(b"abc", 1024) == [b"abc"]


def test_empty_input_gives_no_chunks():
    assert split_into_chunks(b"", 4) == []
    assert list(iter_chunks(io.BytesIO(b""), 4)) == []


def test_chunks_join_back_to_original():
    data = os.urandom(10_000)
    assert b"".join(split_into_chunks(data, 333)) == data


@pytest.mark.parametrize("bad", [0, -1, 1.5, None, True])
def test_invalid_chunk_size(bad):
    with pytest.raises(ValueError):
        split_into_chunks(b"abc", bad)
    with pytest.raises(ValueError):
        list(iter_chunks(io.BytesIO(b"abc"), bad))


class TrickleStream(io.RawIOBase):
    """Returns at most 7 bytes per read(), like a slow socket."""

    def __init__(self, data):
        self._buf = io.BytesIO(data)

    def readable(self):
        return True

    def read(self, n=-1):
        return self._buf.read(min(n, 7) if n and n > 0 else 7)


@pytest.mark.parametrize("size", [0, 1, 99, 100, 101, 1000, 1234])
def test_stream_chunks_match_in_memory_chunks(size):
    data = os.urandom(size)
    assert list(iter_chunks(TrickleStream(data), 100)) == split_into_chunks(data, 100)
