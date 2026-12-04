"""Asynchronous DNS resolver with pre-flight SSRF IP validation."""

import asyncio
import ipaddress
from typing import Any, Protocol, cast

import aiodns

from internal.security.ip_filter import SSRFBlockedError, validate_ip


class DNSRecord(Protocol):
    """Minimal protocol for aiodns query result records."""

    host: str


class AsyncDNSClient(Protocol):
    """Protocol matching ``aiodns.DNSResolver.query`` for dependency injection."""

    async def query(self, host: str, qtype: str) -> list[Any]: ...


class DNSResolutionError(RuntimeError):
    """Raised when DNS resolution fails or returns no usable records."""


class DNSTimeoutError(DNSResolutionError):
    """Raised when DNS resolution times out."""


def _is_dns_timeout(err: BaseException) -> bool:
    if isinstance(err, TimeoutError):
        return True
    if isinstance(err, aiodns.error.DNSError):
        return bool(err.args and err.args[0] == aiodns.error.ARES_ETIMEOUT)
    return False


def _extract_ip_literal(hostname: str) -> str | None:
    cleaned = hostname.strip()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    if "%" in cleaned:
        return cleaned
    try:
        ipaddress.ip_address(cleaned)
    except ValueError:
        return None
    return cleaned


class SafeDNSResolver:
    """Resolves A and AAAA records via ``aiodns`` and validates every IP.

    If the target is already an IP literal, it is validated directly without
    issuing any DNS queries. If any returned A/AAAA record is blocked, the
    entire resolution is rejected with ``SSRFBlockedError``.
    """

    def __init__(
        self,
        resolver: AsyncDNSClient | None = None,
        timeout_seconds: float = 2.0,
    ) -> None:
        self._resolver = resolver
        self._timeout_seconds = timeout_seconds

    def _get_resolver(self) -> AsyncDNSClient:
        if self._resolver is None:
            self._resolver = cast(
                "AsyncDNSClient",
                aiodns.DNSResolver(timeout=self._timeout_seconds),
            )
        return self._resolver

    async def _query_type(self, hostname: str, qtype: str) -> list[str]:
        resolver = self._get_resolver()
        records = await asyncio.wait_for(
            resolver.query(hostname, qtype),
            timeout=self._timeout_seconds,
        )
        return [str(record.host) for record in records if getattr(record, "host", None)]

    async def resolve(self, hostname: str) -> tuple[str, ...]:
        """Resolve ``hostname`` to a tuple of validated public IP strings."""
        cleaned = hostname.strip().rstrip(".")
        if not cleaned:
            raise SSRFBlockedError("Empty hostname is not permitted", reason="invalid_host")

        ip_literal = _extract_ip_literal(cleaned)
        if ip_literal is not None:
            validated = validate_ip(ip_literal)
            return (str(validated),)

        results = await asyncio.gather(
            self._query_type(cleaned, "A"),
            self._query_type(cleaned, "AAAA"),
            return_exceptions=True,
        )

        raw_ips: list[str] = []
        errors: list[BaseException] = []
        for res in results:
            if isinstance(res, BaseException):
                errors.append(res)
            else:
                raw_ips.extend(res)

        if not raw_ips:
            if errors and any(_is_dns_timeout(err) for err in errors):
                raise DNSTimeoutError(f"DNS resolution timed out for {cleaned}")
            raise DNSResolutionError(f"No A/AAAA records resolved for {cleaned}")

        validated_ips: list[str] = []
        for raw_ip in raw_ips:
            validated = validate_ip(raw_ip)
            validated_ips.append(str(validated))

        return tuple(dict.fromkeys(validated_ips))
