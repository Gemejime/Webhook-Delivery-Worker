"""Socket-level IP-pinned HTTP/TLS transport using httpcore AsyncNetworkBackend."""

import ssl
import time
from collections.abc import Iterable
from typing import Any

import httpcore
import httpx

from internal.security.dns_resolver import SafeDNSResolver

SOCKET_OPTION = (
    tuple[int, int, int] | tuple[int, int, bytes | bytearray] | tuple[int, int, None, int]
)


class PinnedAsyncNetworkBackend(httpcore.AsyncNetworkBackend):
    """``httpcore.AsyncNetworkBackend`` that resolves and pins public IPs per connection.

    Eliminates DNS rebinding (TOCTOU) attacks by resolving hostnames via
    ``SafeDNSResolver`` and dialing the validated IP literal directly while
    allowing ``httpcore`` to preserve the original hostname for TLS SNI,
    certificate verification, and the HTTP ``Host`` header.
    """

    def __init__(
        self,
        dns_resolver: SafeDNSResolver,
        inner_backend: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._dns_resolver = dns_resolver
        self._inner_backend: httpcore.AsyncNetworkBackend = (
            inner_backend if inner_backend is not None else httpcore.AnyIOBackend()
        )

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        """Resolve ``host`` via ``SafeDNSResolver`` and dial validated IPs in order."""
        validated_ips = await self._dns_resolver.resolve(host)
        last_error: Exception | None = None
        deadline = time.monotonic() + timeout if timeout is not None else None

        for ip in validated_ips:
            attempt_timeout = timeout
            if deadline is not None:
                attempt_timeout = deadline - time.monotonic()
                if attempt_timeout <= 0.0:
                    last_error = httpcore.ConnectTimeout(
                        f"Connection timeout budget exhausted for {host}:{port}"
                    )
                    break

            try:
                return await self._inner_backend.connect_tcp(
                    host=ip,
                    port=port,
                    timeout=attempt_timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout, OSError) as exc:
                last_error = exc

        if isinstance(last_error, httpcore.ConnectTimeout):
            raise httpcore.ConnectTimeout(
                f"Timed out connecting to any validated IP for {host}:{port}"
            ) from last_error
        if last_error is not None:
            raise httpcore.ConnectError(
                f"Failed to connect to any validated IP for {host}:{port}"
            ) from last_error
        raise httpcore.ConnectError(f"No validated IPs available for {host}:{port}")

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        """Reject Unix domain socket connections in the egress DMZ."""
        raise httpcore.ConnectError("Unix domain socket connections are disabled")

    async def sleep(self, seconds: float) -> None:
        """Delegate async sleep to the underlying network backend."""
        await self._inner_backend.sleep(seconds)


class PinnedHTTPTransport(httpx.AsyncHTTPTransport):
    """``httpx.AsyncHTTPTransport`` backed by ``PinnedAsyncNetworkBackend``."""

    def __init__(
        self,
        *,
        dns_resolver: SafeDNSResolver,
        inner_backend: httpcore.AsyncNetworkBackend | None = None,
        keepalive_expiry: float = 10.0,
        max_connections: int = 100,
        max_keepalive_connections: int = 20,
        ssl_context: ssl.SSLContext | None = None,
        http2: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if http2:
            raise ValueError(
                "HTTP/2 is disabled for guarded webhook delivery until "
                "transport-level connection abort is supported"
            )
        pinned_backend = PinnedAsyncNetworkBackend(
            dns_resolver=dns_resolver,
            inner_backend=inner_backend,
        )
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=ssl_context,
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
            keepalive_expiry=keepalive_expiry,
            http2=http2,
            network_backend=pinned_backend,
        )


def create_pinned_async_client(
    *,
    dns_resolver: SafeDNSResolver | None = None,
    inner_backend: httpcore.AsyncNetworkBackend | None = None,
    connect_timeout: float = 5.0,
    read_timeout: float = 10.0,
    keepalive_expiry: float = 10.0,
    max_connections: int = 100,
    max_keepalive_connections: int = 20,
) -> httpx.AsyncClient:
    """Create an ``httpx.AsyncClient`` with socket-level IP pinning and no redirects."""
    resolver = dns_resolver if dns_resolver is not None else SafeDNSResolver()
    transport = PinnedHTTPTransport(
        dns_resolver=resolver,
        inner_backend=inner_backend,
        keepalive_expiry=keepalive_expiry,
        max_connections=max_connections,
        max_keepalive_connections=max_keepalive_connections,
    )
    timeout = httpx.Timeout(
        connect=connect_timeout,
        read=read_timeout,
        write=read_timeout,
        pool=connect_timeout,
    )
    return httpx.AsyncClient(
        transport=transport,
        timeout=timeout,
        follow_redirects=False,
    )
