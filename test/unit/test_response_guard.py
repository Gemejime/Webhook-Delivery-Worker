"""Unit tests for the 64 KB streaming response guard."""

import gzip
from collections.abc import AsyncIterator

import httpx
import pytest

from internal.transport.response_guard import (
    DEFAULT_MAX_RESPONSE_BYTES,
    BoundedResponse,
    ResponseBombError,
    read_bounded_response,
)


class _TrackingAsyncStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks
        self.closed = False
        self.chunks_yielded = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            self.chunks_yielded += 1
            yield chunk

    async def aclose(self) -> None:
        self.closed = True


def _make_response(
    chunks: list[bytes],
    *,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
) -> tuple[httpx.Response, _TrackingAsyncStream]:
    stream = _TrackingAsyncStream(chunks)
    response = httpx.Response(
        status_code=status_code,
        headers=headers or {},
        stream=stream,
    )
    return response, stream


async def test_exact_64kb_boundary_succeeds() -> None:
    payload = b"a" * DEFAULT_MAX_RESPONSE_BYTES
    response, _ = _make_response([payload[:32768], payload[32768:]])

    bounded = await read_bounded_response(response)
    assert isinstance(bounded, BoundedResponse)
    assert bounded.status_code == 200
    assert bounded.bytes_read == 65536
    assert bounded.body == payload


async def test_64kb_plus_one_raises_and_closes_stream() -> None:
    payload = b"b" * (DEFAULT_MAX_RESPONSE_BYTES + 1)
    response, stream = _make_response([payload[:65536], payload[65536:]])

    with pytest.raises(ResponseBombError) as exc_info:
        await read_bounded_response(response)

    assert exc_info.value.bytes_read == 65537
    assert exc_info.value.status_code == 200
    assert stream.closed is True


async def test_content_length_exceeding_limit_fast_rejects() -> None:
    response, stream = _make_response(
        [b"should-never-be-read"],
        status_code=200,
        headers={"Content-Length": str(DEFAULT_MAX_RESPONSE_BYTES + 1)},
    )

    with pytest.raises(ResponseBombError) as exc_info:
        await read_bounded_response(response)

    assert exc_info.value.bytes_read == 0
    assert stream.chunks_yielded == 0
    assert stream.closed is True


async def test_chunked_stream_terminates_immediately_on_violation() -> None:
    chunks = [b"c" * 16384 for _ in range(10)]
    response, stream = _make_response(chunks, status_code=502)

    with pytest.raises(ResponseBombError) as exc_info:
        await read_bounded_response(response)

    assert exc_info.value.status_code == 502
    assert exc_info.value.bytes_read == 16384 * 5
    assert stream.chunks_yielded == 5
    assert stream.closed is True


async def test_gzip_bomb_wire_bytes_not_auto_decompressed() -> None:
    # 512 KB of zeros compresses to < 1 KB of gzip wire bytes.
    uncompressed = b"\x00" * (512 * 1024)
    compressed = gzip.compress(uncompressed)
    assert len(compressed) < DEFAULT_MAX_RESPONSE_BYTES

    response, _ = _make_response(
        [compressed],
        headers={"Content-Encoding": "gzip"},
    )
    bounded = await read_bounded_response(response)
    assert bounded.bytes_read == len(compressed)
    assert bounded.body == compressed


@pytest.mark.parametrize("bad_limit", [0, -1, DEFAULT_MAX_RESPONSE_BYTES + 1])
async def test_read_bounded_response_rejects_invalid_max_bytes(bad_limit: int) -> None:
    response, stream = _make_response([b"ok"])
    with pytest.raises(ValueError, match="max_bytes"):
        await read_bounded_response(response, max_bytes=bad_limit)
    assert stream.closed is True


async def test_read_bounded_response_allows_smaller_limit() -> None:
    response, stream = _make_response([b"a" * 100])
    with pytest.raises(ResponseBombError):
        await read_bounded_response(response, max_bytes=50)
    assert stream.closed is True
