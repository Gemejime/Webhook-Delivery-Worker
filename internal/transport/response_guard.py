"""Streaming HTTP response guard enforcing a hard 64 KB wire-byte ceiling."""

from dataclasses import dataclass

import httpx

DEFAULT_MAX_RESPONSE_BYTES = 65536


class ResponseBombError(Exception):
    """Raised when a downstream HTTP response exceeds the allowed byte ceiling."""

    def __init__(self, *, bytes_read: int, status_code: int, max_bytes: int) -> None:
        self.bytes_read = bytes_read
        self.status_code = status_code
        self.max_bytes = max_bytes
        super().__init__(
            f"Downstream response exceeded {max_bytes} bytes "
            f"(bytes_read={bytes_read}, status_code={status_code})"
        )


@dataclass(frozen=True, slots=True)
class BoundedResponse:
    """Bounded downstream HTTP response holding raw, un-decompressed wire bytes."""

    status_code: int
    headers: httpx.Headers
    body: bytes
    bytes_read: int


async def read_bounded_response(
    response: httpx.Response,
    *,
    max_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
) -> BoundedResponse:
    """Stream raw wire bytes from ``response`` and sever the socket if ``max_bytes`` is exceeded.

    Uses ``response.aiter_raw()`` instead of ``aiter_bytes()`` so compressed
    payloads (e.g., gzip bombs) are never auto-decompressed into memory.
    Enforces a hard ceiling of ``DEFAULT_MAX_RESPONSE_BYTES`` (65,536 bytes).
    """
    if max_bytes < 1 or max_bytes > DEFAULT_MAX_RESPONSE_BYTES:
        await response.aclose()
        raise ValueError(
            f"max_bytes must be between 1 and {DEFAULT_MAX_RESPONSE_BYTES}, got {max_bytes}"
        )

    content_length_raw = response.headers.get("content-length")
    if content_length_raw is not None:
        try:
            content_length = int(content_length_raw.strip())
        except ValueError:
            content_length = -1
        if content_length > max_bytes:
            await response.aclose()
            raise ResponseBombError(
                bytes_read=0,
                status_code=response.status_code,
                max_bytes=max_bytes,
            )

    buffer = bytearray()
    bytes_read = 0

    async for chunk in response.aiter_raw():
        if not chunk:
            continue
        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            await response.aclose()
            raise ResponseBombError(
                bytes_read=bytes_read,
                status_code=response.status_code,
                max_bytes=max_bytes,
            )
        buffer.extend(chunk)

    return BoundedResponse(
        status_code=response.status_code,
        headers=response.headers,
        body=bytes(buffer),
        bytes_read=bytes_read,
    )
