"""Shared test-only DNS and pinned-to-local socket redirect helpers for chaos tests."""

from collections.abc import Iterable
from dataclasses import dataclass

import httpcore

from internal.security.dns_resolver import SafeDNSResolver
from internal.transport.pinned_transport import SOCKET_OPTION

PINNED_PUBLIC_IP = "93.184.216.34"


@dataclass(frozen=True, slots=True)
class _DNSRecord:
    host: str


class StaticPublicDNSClient:
    """Test-only async DNS client returning a fixed public IPv4 address."""

    def __init__(self, ip: str = PINNED_PUBLIC_IP) -> None:
        self._ip = ip

    async def query(self, host: str, qtype: str) -> list[_DNSRecord]:
        if qtype == "A":
            return [_DNSRecord(host=self._ip)]
        return []


def make_test_dns_resolver(ip: str = PINNED_PUBLIC_IP) -> SafeDNSResolver:
    """Create a ``SafeDNSResolver`` that resolves any hostname to ``ip``."""
    return SafeDNSResolver(resolver=StaticPublicDNSClient(ip=ip))


class LocalRedirectBackend(httpcore.AsyncNetworkBackend):
    """Test-only ``httpcore.AsyncNetworkBackend`` redirecting pinned public IPs to 127.0.0.1.

    Exercises full ``PinnedHTTPTransport`` DNS resolution, IP filtering, and IP
    pinning over real OS TCP sockets without weakening ``ip_filter.py``.
    """

    def __init__(
        self,
        *,
        local_port: int,
        expected_pinned_ip: str = PINNED_PUBLIC_IP,
        inner: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._local_port = local_port
        self._expected_pinned_ip = expected_pinned_ip
        self._inner: httpcore.AsyncNetworkBackend = (
            inner if inner is not None else httpcore.AnyIOBackend()
        )
        self.dialed_targets: list[tuple[str, int]] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.dialed_targets.append((host, port))
        if host != self._expected_pinned_ip:
            raise AssertionError(
                f"Expected PinnedAsyncNetworkBackend to dial {self._expected_pinned_ip}, got {host}"
            )
        return await self._inner.connect_tcp(
            host="127.0.0.1",
            port=self._local_port,
            timeout=timeout,
            local_address=local_address,
            socket_options=socket_options,
        )

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("Unix domain socket connections are disabled")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)
