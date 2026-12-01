"""Short-keepalive async HTTP client pool backed by socket-level IP pinning."""

from __future__ import annotations

from typing import TYPE_CHECKING, Self

import httpx

from internal.config.settings import Settings, get_settings
from internal.security.dns_resolver import SafeDNSResolver
from internal.transport.pinned_transport import PinnedHTTPTransport
from internal.transport.response_guard import BoundedResponse, read_bounded_response

if TYPE_CHECKING:
    import ssl
    from types import TracebackType

    import httpcore

_MAX_KEEPALIVE_EXPIRY_SECONDS = 10.0


class WebhookClientPool:
    """Async HTTP egress pool with IP pinning, short keepalive, and 64 KB response guard."""

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        dns_resolver: SafeDNSResolver | None = None,
        inner_backend: httpcore.AsyncNetworkBackend | None = None,
        ssl_context: ssl.SSLContext | None = None,
        http2: bool = False,
    ) -> None:
        self._settings = settings if settings is not None else get_settings()
        if self._settings.HTTP_KEEPALIVE_EXPIRY_SECONDS > _MAX_KEEPALIVE_EXPIRY_SECONDS:
            raise ValueError(
                f"HTTP_KEEPALIVE_EXPIRY_SECONDS must be <= {_MAX_KEEPALIVE_EXPIRY_SECONDS}"
            )

        resolver = (
            dns_resolver
            if dns_resolver is not None
            else SafeDNSResolver(timeout_seconds=self._settings.DNS_TIMEOUT_SECONDS)
        )
        self._transport = PinnedHTTPTransport(
            dns_resolver=resolver,
            inner_backend=inner_backend,
            keepalive_expiry=self._settings.HTTP_KEEPALIVE_EXPIRY_SECONDS,
            max_connections=self._settings.HTTP_MAX_CONNECTIONS,
            max_keepalive_connections=self._settings.HTTP_MAX_KEEPALIVE_CONNECTIONS,
            ssl_context=ssl_context,
            http2=http2,
        )
        timeout = httpx.Timeout(
            connect=self._settings.HTTP_CONNECT_TIMEOUT_SECONDS,
            read=self._settings.HTTP_READ_TIMEOUT_SECONDS,
            write=self._settings.HTTP_READ_TIMEOUT_SECONDS,
            pool=self._settings.HTTP_CONNECT_TIMEOUT_SECONDS,
        )
        self._client = httpx.AsyncClient(
            transport=self._transport,
            timeout=timeout,
            follow_redirects=False,
        )

    @property
    def client(self) -> httpx.AsyncClient:
        """Return the underlying ``httpx.AsyncClient`` instance."""
        return self._client

    @property
    def transport(self) -> PinnedHTTPTransport:
        """Return the underlying ``PinnedHTTPTransport`` instance."""
        return self._transport

    async def post_webhook(
        self,
        url: str,
        *,
        content: bytes,
        headers: dict[str, str],
        max_response_bytes: int | None = None,
    ) -> BoundedResponse:
        """Dispatch a signed webhook ``POST`` using streaming bounded response reading."""
        limit = (
            max_response_bytes
            if max_response_bytes is not None
            else self._settings.RESPONSE_MAX_BYTES
        )
        async with self._client.stream("POST", url, content=content, headers=headers) as response:
            return await read_bounded_response(response, max_bytes=limit)

    async def aclose(self) -> None:
        """Close the underlying async HTTP client and connection pool."""
        await self._client.aclose()

    async def __aenter__(self) -> Self:
        """Enter async context manager."""
        await self._client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit async context manager and close pooled connections."""
        await self._client.__aexit__(exc_type, exc_val, exc_tb)
