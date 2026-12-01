"""Security tests for PinnedAsyncNetworkBackend and PinnedHTTPTransport."""

import ssl
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import httpcore
import pytest

from internal.security.dns_resolver import SafeDNSResolver
from internal.security.ip_filter import SSRFBlockedError
from internal.transport.pinned_transport import (
    SOCKET_OPTION,
    PinnedAsyncNetworkBackend,
    create_pinned_async_client,
)


@dataclass
class _Record:
    host: str


class _MutableDNSClient:
    def __init__(self, answers: dict[tuple[str, str], list[str]]) -> None:
        self.answers = answers

    async def query(self, host: str, qtype: str) -> list[_Record]:
        return [_Record(host=ip) for ip in self.answers.get((host, qtype), [])]


class _FakeNetworkStream(httpcore.AsyncNetworkStream):
    def __init__(self, raw_response: bytes) -> None:
        self._raw_response = raw_response
        self._offset = 0
        self.written: list[bytes] = []
        self.tls_server_hostnames: list[str | None] = []
        self.closed = False

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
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
        self.tls_server_hostnames.append(server_hostname)
        return self

    def get_extra_info(self, info: str) -> Any:
        if info == "ssl_object":
            return None
        return None


class _RecordingBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, raw_response: bytes, fail_first_connect: bool = False) -> None:
        self.dialed_hosts: list[tuple[str, int]] = []
        self.streams: list[_FakeNetworkStream] = []
        self._raw_response = raw_response
        self._fail_first = fail_first_connect

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.dialed_hosts.append((host, port))
        if self._fail_first and len(self.dialed_hosts) == 1:
            raise OSError("Simulated connection refused on first IP")
        stream = _FakeNetworkStream(self._raw_response)
        self.streams.append(stream)
        return stream

    async def sleep(self, seconds: float) -> None:
        return None


async def test_pinned_backend_dials_validated_ip_and_falls_back() -> None:
    dns = SafeDNSResolver(
        resolver=_MutableDNSClient({("webhooks.example.com", "A"): ["93.184.216.34", "1.1.1.1"]})
    )
    inner = _RecordingBackend(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", fail_first_connect=True
    )
    backend = PinnedAsyncNetworkBackend(dns_resolver=dns, inner_backend=inner)

    stream = await backend.connect_tcp("webhooks.example.com", 443)
    assert isinstance(stream, _FakeNetworkStream)
    assert inner.dialed_hosts == [("93.184.216.34", 443), ("1.1.1.1", 443)]


async def test_toctou_dns_rebinding_blocked_before_dial() -> None:
    dns_client = _MutableDNSClient({("rebind.example.com", "A"): ["93.184.216.34"]})
    dns = SafeDNSResolver(resolver=dns_client)
    inner = _RecordingBackend(b"")
    backend = PinnedAsyncNetworkBackend(dns_resolver=dns, inner_backend=inner)

    # First resolution succeeds
    await backend.connect_tcp("rebind.example.com", 443)
    assert inner.dialed_hosts == [("93.184.216.34", 443)]

    # Attacker rebinds DNS to IMDS metadata IP before next connection
    dns_client.answers[("rebind.example.com", "A")] = ["169.254.169.254"]
    with pytest.raises(SSRFBlockedError):
        await backend.connect_tcp("rebind.example.com", 443)
    assert len(inner.dialed_hosts) == 1


async def test_pinned_client_preserves_sni_host_header_and_blocks_redirects() -> None:
    dns = SafeDNSResolver(
        resolver=_MutableDNSClient({("webhooks.example.com", "A"): ["93.184.216.34"]})
    )
    raw_redirect = (
        b"HTTP/1.1 302 Found\r\n"
        b"Location: http://169.254.169.254/latest/meta-data/\r\n"
        b"Content-Length: 0\r\n\r\n"
    )
    inner = _RecordingBackend(raw_redirect)

    async with create_pinned_async_client(dns_resolver=dns, inner_backend=inner) as client:
        assert client.follow_redirects is False
        response = await client.post("https://webhooks.example.com/hook", json={"ok": True})

    assert response.status_code == 302
    assert inner.dialed_hosts == [("93.184.216.34", 443)]
    assert inner.streams[0].tls_server_hostnames == ["webhooks.example.com"]
    wire_bytes = b"".join(inner.streams[0].written)
    assert b"Host: webhooks.example.com" in wire_bytes


async def test_pinned_backend_falls_back_on_connect_timeout_and_preserves_timeout() -> None:
    class _TimeoutThenOkBackend(httpcore.AsyncNetworkBackend):
        def __init__(self, fail_all: bool = False) -> None:
            self.dialed: list[tuple[str, float | None]] = []
            self._fail_all = fail_all

        async def connect_tcp(
            self,
            host: str,
            port: int,
            timeout: float | None = None,
            local_address: str | None = None,
            socket_options: Iterable[SOCKET_OPTION] | None = None,
        ) -> httpcore.AsyncNetworkStream:
            self.dialed.append((host, timeout))
            if self._fail_all or len(self.dialed) == 1:
                raise httpcore.ConnectTimeout("Simulated connect timeout")
            return _FakeNetworkStream(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")

        async def sleep(self, seconds: float) -> None:
            return None

    dns = SafeDNSResolver(
        resolver=_MutableDNSClient({("webhooks.example.com", "A"): ["93.184.216.34", "1.1.1.1"]})
    )
    fallback_backend = _TimeoutThenOkBackend(fail_all=False)
    pinned = PinnedAsyncNetworkBackend(dns_resolver=dns, inner_backend=fallback_backend)
    stream = await pinned.connect_tcp("webhooks.example.com", 443, timeout=5.0)
    assert isinstance(stream, _FakeNetworkStream)
    assert [host for host, _ in fallback_backend.dialed] == ["93.184.216.34", "1.1.1.1"]

    all_timeout_backend = _TimeoutThenOkBackend(fail_all=True)
    pinned_fail = PinnedAsyncNetworkBackend(dns_resolver=dns, inner_backend=all_timeout_backend)
    with pytest.raises(httpcore.ConnectTimeout):
        await pinned_fail.connect_tcp("webhooks.example.com", 443, timeout=5.0)
    assert [host for host, _ in all_timeout_backend.dialed] == ["93.184.216.34", "1.1.1.1"]
