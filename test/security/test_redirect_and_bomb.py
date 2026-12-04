"""Security tests for 3xx redirect trapping and >64 KB response bomb disconnection."""

import ssl
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import httpcore
import pytest

from internal.security.dns_resolver import SafeDNSResolver
from internal.transport.client_pool import WebhookClientPool
from internal.transport.pinned_transport import SOCKET_OPTION
from internal.transport.response_guard import ResponseBombError


@dataclass
class _Record:
    host: str


class _PublicDNSClient:
    async def query(self, host: str, qtype: str) -> list[_Record]:
        if qtype == "A":
            return [_Record(host="93.184.216.34")]
        return []


class _BombStream(httpcore.AsyncNetworkStream):
    def __init__(self, raw_chunks: list[bytes]) -> None:
        self._chunks = list(raw_chunks)
        self.closed = False

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        if not self._chunks:
            return b""
        head = self._chunks.pop(0)
        if len(head) <= max_bytes:
            return head
        self._chunks.insert(0, head[max_bytes:])
        return head[:max_bytes]

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        return None

    async def aclose(self) -> None:
        self.closed = True

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        return self

    def get_extra_info(self, info: str) -> Any:
        return None


class _BombBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, raw_chunks: list[bytes]) -> None:
        self._raw_chunks = raw_chunks
        self.dialed_hosts: list[tuple[str, int]] = []
        self.streams: list[_BombStream] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.dialed_hosts.append((host, port))
        stream = _BombStream(self._raw_chunks)
        self.streams.append(stream)
        return stream

    async def sleep(self, seconds: float) -> None:
        return None


@pytest.mark.parametrize("status_code", [301, 302])
async def test_redirect_to_imds_is_never_followed(status_code: int) -> None:
    dns = SafeDNSResolver(resolver=_PublicDNSClient())
    redirect_response = (
        f"HTTP/1.1 {status_code} Redirect\r\n"
        "Location: http://169.254.169.254/latest/meta-data/\r\n"
        "Content-Length: 0\r\n\r\n"
    ).encode("ascii")
    backend = _BombBackend([redirect_response])

    async with WebhookClientPool(dns_resolver=dns, inner_backend=backend) as pool:
        response = await pool.post_webhook(
            "https://evil-redirector.example.com/hook",
            content=b'{"event":"test"}',
            headers={"Content-Type": "application/json"},
        )

    assert response.status_code == status_code
    assert backend.dialed_hosts == [("93.184.216.34", 443)]


async def test_streaming_response_bomb_severs_socket_without_oom() -> None:
    dns = SafeDNSResolver(resolver=_PublicDNSClient())
    headers_bytes = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
    chunk_payload = b"A" * 16384
    chunk_frame = f"{len(chunk_payload):x}\r\n".encode("ascii") + chunk_payload + b"\r\n"
    # 10 chunks = 160 KB (> 64 KB limit), plus terminator
    raw_chunks = [headers_bytes] + [chunk_frame] * 10 + [b"0\r\n\r\n"]
    backend = _BombBackend(raw_chunks)

    async with WebhookClientPool(dns_resolver=dns, inner_backend=backend) as pool:
        with pytest.raises(ResponseBombError) as exc_info:
            await pool.post_webhook(
                "https://bomb.example.com/hook",
                content=b'{"event":"test"}',
                headers={"Content-Type": "application/json"},
            )
        assert backend.streams[0].closed is True

    assert exc_info.value.bytes_read > 65536
