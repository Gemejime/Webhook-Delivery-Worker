"""Unit tests for WebhookClientPool configuration, timeouts, and lifecycle."""

import asyncio
import ssl
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import httpcore
import httpx
import pytest

from internal.config.settings import Settings
from internal.security.dns_resolver import SafeDNSResolver
from internal.transport.client_pool import WebhookClientPool
from internal.transport.pinned_transport import SOCKET_OPTION


@dataclass
class _Record:
    host: str


class _StaticDNSClient:
    def __init__(self, ips: list[str]) -> None:
        self._ips = ips

    async def query(self, host: str, qtype: str) -> list[_Record]:
        if qtype == "A":
            return [_Record(host=ip) for ip in self._ips]
        return []


class _FakeStream(httpcore.AsyncNetworkStream):
    def __init__(self, raw_response: bytes, *, stall_read_seconds: float = 0.0) -> None:
        self._raw_response = raw_response
        self._offset = 0
        self._stall = stall_read_seconds
        self.written: list[bytes] = []
        self.closed = False

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        if self._stall > 0:
            if timeout is not None and self._stall > timeout:
                await asyncio.sleep(timeout)
                raise httpcore.ReadTimeout("Simulated read timeout")
            await asyncio.sleep(self._stall)
        if self._offset >= len(self._raw_response):
            return b""
        chunk = self._raw_response[self._offset : self._offset + max_bytes]
        self._offset += len(chunk)
        return chunk

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        self.written.append(buffer)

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


class _FakeBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, raw_response: bytes, *, stall_read_seconds: float = 0.0) -> None:
        self._raw_response = raw_response
        self._stall = stall_read_seconds
        self.dialed: list[tuple[str, int]] = []
        self.streams: list[_FakeStream] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.dialed.append((host, port))
        stream = _FakeStream(self._raw_response, stall_read_seconds=self._stall)
        self.streams.append(stream)
        return stream

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


async def test_client_pool_wires_settings_and_enforces_invariants() -> None:
    settings = Settings()
    dns = SafeDNSResolver(resolver=_StaticDNSClient(["93.184.216.34"]))
    backend = _FakeBackend(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")

    async with WebhookClientPool(
        settings=settings,
        dns_resolver=dns,
        inner_backend=backend,
    ) as pool:
        assert pool.client.follow_redirects is False
        assert pool.client.timeout.connect == settings.HTTP_CONNECT_TIMEOUT_SECONDS
        assert pool.client.timeout.read == settings.HTTP_READ_TIMEOUT_SECONDS
        assert pool.client.timeout.write == settings.HTTP_READ_TIMEOUT_SECONDS
        assert pool.client.timeout.pool == settings.HTTP_CONNECT_TIMEOUT_SECONDS

        httpcore_pool = pool.transport._pool
        assert httpcore_pool._max_connections == 2500
        assert httpcore_pool._max_keepalive_connections == 256
        assert httpcore_pool._keepalive_expiry <= 10.0


async def test_client_pool_rejects_keepalive_above_10_seconds() -> None:
    bad_settings = Settings.model_construct(HTTP_KEEPALIVE_EXPIRY_SECONDS=15.0)
    with pytest.raises(ValueError, match="HTTP_KEEPALIVE_EXPIRY_SECONDS"):
        WebhookClientPool(settings=bad_settings)


async def test_client_pool_enforces_response_ceiling_and_disables_http2() -> None:
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        Settings(RESPONSE_MAX_BYTES=65537)

    bad_settings = Settings.model_construct(RESPONSE_MAX_BYTES=70000)
    with pytest.raises(ValueError, match="RESPONSE_MAX_BYTES"):
        WebhookClientPool(settings=bad_settings)

    with pytest.raises(ValueError, match="HTTP/2"):
        WebhookClientPool(http2=True)

    dns = SafeDNSResolver(resolver=_StaticDNSClient(["93.184.216.34"]))
    backend = _FakeBackend(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
    async with WebhookClientPool(dns_resolver=dns, inner_backend=backend) as pool:
        with pytest.raises(ValueError, match="max_response_bytes"):
            await pool.post_webhook(
                "https://hooks.example.com/ingest",
                content=b"{}",
                headers={"Content-Type": "application/json"},
                max_response_bytes=65537,
            )


async def test_client_pool_post_webhook_preserves_host_and_wire_bytes() -> None:
    dns = SafeDNSResolver(resolver=_StaticDNSClient(["93.184.216.34"]))
    backend = _FakeBackend(b"HTTP/1.1 202 Accepted\r\nContent-Length: 8\r\n\r\naccepted")
    signed_body = b'{"a":1,"b":2}'
    headers = {
        "Content-Type": "application/json",
        "X-Signature-256": "sha256=deadbeef",
        "X-Timestamp": "1700000000",
        "X-Delivery-ID": "deliv-1",
    }

    pool = WebhookClientPool(dns_resolver=dns, inner_backend=backend)
    try:
        resp = await pool.post_webhook(
            "https://hooks.example.com/ingest",
            content=signed_body,
            headers=headers,
        )
        assert resp.status_code == 202
        assert resp.body == b"accepted"
        assert backend.dialed == [("93.184.216.34", 443)]
        wire = b"".join(backend.streams[0].written)
        assert b"Host: hooks.example.com" in wire
        assert wire.endswith(signed_body)
    finally:
        await pool.aclose()


async def test_client_pool_read_timeout_on_slowloris_stream() -> None:
    settings = Settings(HTTP_READ_TIMEOUT_SECONDS=0.05, HTTP_CONNECT_TIMEOUT_SECONDS=0.5)
    dns = SafeDNSResolver(resolver=_StaticDNSClient(["93.184.216.34"]))
    backend = _FakeBackend(b"", stall_read_seconds=0.5)

    async with WebhookClientPool(
        settings=settings,
        dns_resolver=dns,
        inner_backend=backend,
    ) as pool:
        with pytest.raises(httpx.ReadTimeout):
            await pool.post_webhook(
                "https://slow.example.com/hook",
                content=b"{}",
                headers={"Content-Type": "application/json"},
            )
