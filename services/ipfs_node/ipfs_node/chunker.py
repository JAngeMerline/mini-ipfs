"""Splitting data into fixed-size chunks."""
from typing import BinaryIO, Iterator

DEFAULT_CHUNK_SIZE = 256 * 1024


def _check_chunk_size(chunk_size: int) -> None:
    if not isinstance(chunk_size, int) or isinstance(chunk_size, bool) or chunk_size <= 0:
        raise ValueError(f"chunk_size must be a positive integer, got {chunk_size!r}")


def split_into_chunks(data: bytes, chunk_size: int = DEFAULT_CHUNK_SIZE) -> list[bytes]:
    """Split bytes into chunks of exactly chunk_size; only the last may be shorter.

    Empty input gives no chunks.
    """
    _check_chunk_size(chunk_size)
    return [bytes(data[i:i + chunk_size]) for i in range(0, len(data), chunk_size)]


def iter_chunks(stream: BinaryIO, chunk_size: int = DEFAULT_CHUNK_SIZE) -> Iterator[bytes]:
    """Read a binary stream and yield chunks with the same boundaries as split_into_chunks.

    Works with streams whose read() returns fewer bytes than asked for.
    """
    _check_chunk_size(chunk_size)
    buf = bytearray()
    while True:
        piece = stream.read(chunk_size - len(buf))
        if not piece:
            break
        buf += piece
        if len(buf) == chunk_size:
            yield bytes(buf)
            buf.clear()
    if buf:
        yield bytes(buf)
