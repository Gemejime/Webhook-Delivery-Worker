"""Security tests for SafeDNSResolver (dual-stack spoofing, IP literals, timeouts)."""

from dataclasses import dataclass

import aiodns
import pytest

from internal.security.dns_resolver import DNSResolutionError, DNSTimeoutError, SafeDNSResolver
from internal.security.ip_filter import SSRFBlockedError


@dataclass
class _Record:
    host: str


class _FakeAiodnsClient:
    def __init__(self, mapping: dict[tuple[str, str], list[str] | Exception]) -> None:
        self._mapping = mapping
        self.queries: list[tuple[str, str]] = []

    async def query(self, host: str, qtype: str) -> list[_Record]:
        self.queries.append((host, qtype))
        result = self._mapping.get((host, qtype))
        if result is None:
            return []
        if isinstance(result, Exception):
            raise result
        return [_Record(host=ip) for ip in result]


async def test_resolves_public_dual_stack_records() -> None:
    fake = _FakeAiodnsClient(
        {
            ("webhooks.example.com", "A"): ["93.184.216.34"],
            ("webhooks.example.com", "AAAA"): ["2606:4700:4700::1111"],
        }
    )
    resolver = SafeDNSResolver(resolver=fake)
    ips = await resolver.resolve("webhooks.example.com")
    assert ips == ("93.184.216.34", "2606:4700:4700::1111")


async def test_rejects_dual_stack_when_any_record_is_ssrf() -> None:
    fake = _FakeAiodnsClient(
        {
            ("evil.example.com", "A"): ["93.184.216.34"],
            ("evil.example.com", "AAAA"): ["::ffff:169.254.169.254"],
        }
    )
    resolver = SafeDNSResolver(resolver=fake)
    with pytest.raises(SSRFBlockedError):
        await resolver.resolve("evil.example.com")


async def test_rejects_ula_fc00_record_in_dual_stack() -> None:
    fake = _FakeAiodnsClient(
        {
            ("ula.example.com", "A"): ["8.8.8.8"],
            ("ula.example.com", "AAAA"): ["fd00::1"],
        }
    )
    resolver = SafeDNSResolver(resolver=fake)
    with pytest.raises(SSRFBlockedError):
        await resolver.resolve("ula.example.com")


async def test_ip_literal_bypasses_dns_and_validates_directly() -> None:
    fake = _FakeAiodnsClient({})
    resolver = SafeDNSResolver(resolver=fake)

    assert await resolver.resolve("8.8.8.8") == ("8.8.8.8",)
    assert await resolver.resolve("[2606:4700:4700::1111]") == ("2606:4700:4700::1111",)
    assert fake.queries == []

    with pytest.raises(SSRFBlockedError):
        await resolver.resolve("169.254.169.254")
    with pytest.raises(SSRFBlockedError):
        await resolver.resolve("[::ffff:169.254.169.254]")
    assert fake.queries == []


async def test_raises_dns_resolution_error_when_no_records() -> None:
    fake = _FakeAiodnsClient({})
    resolver = SafeDNSResolver(resolver=fake)
    with pytest.raises(DNSResolutionError):
        await resolver.resolve("nxdomain.example.com")


async def test_raises_dns_timeout_on_ares_etimeout_and_partial_timeout() -> None:
    ares_timeout = aiodns.error.DNSError(aiodns.error.ARES_ETIMEOUT, "Timeout while contacting DNS")
    ares_notfound = aiodns.error.DNSError(aiodns.error.ARES_ENOTFOUND, "Domain name not found")

    fake_ares_timeout = _FakeAiodnsClient(
        {
            ("timeout.example.com", "A"): ares_timeout,
            ("timeout.example.com", "AAAA"): ares_timeout,
        }
    )
    with pytest.raises(DNSTimeoutError):
        await SafeDNSResolver(resolver=fake_ares_timeout).resolve("timeout.example.com")

    fake_mixed = _FakeAiodnsClient(
        {
            ("mixed.example.com", "A"): ares_notfound,
            ("mixed.example.com", "AAAA"): TimeoutError("timed out"),
        }
    )
    with pytest.raises(DNSTimeoutError):
        await SafeDNSResolver(resolver=fake_mixed).resolve("mixed.example.com")

    fake_both_negative = _FakeAiodnsClient(
        {
            ("missing.example.com", "A"): ares_notfound,
            ("missing.example.com", "AAAA"): ares_notfound,
        }
    )
    with pytest.raises(DNSResolutionError) as exc_info:
        await SafeDNSResolver(resolver=fake_both_negative).resolve("missing.example.com")
    assert not isinstance(exc_info.value, DNSTimeoutError)
