"""Unit tests for zero-I/O SSRF CIDR IP filter."""

import pytest

from internal.security.ip_filter import SSRFBlockedError, is_public_ip, validate_ip


@pytest.mark.parametrize(
    "public_ip",
    [
        "8.8.8.8",
        "1.1.1.1",
        "93.184.216.34",
        "2606:4700:4700::1111",
        "2001:4860:4860::8888",
        "[2606:4700:4700::1111]",
        "192.0.1.255",
        "192.0.3.1",
        "198.17.255.255",
        "198.20.0.1",
        "198.51.99.255",
        "198.51.101.1",
        "203.0.112.255",
        "203.0.114.1",
    ],
)
def test_public_ips_allowed(public_ip: str) -> None:
    assert is_public_ip(public_ip) is True
    parsed = validate_ip(public_ip)
    assert str(parsed)


@pytest.mark.parametrize(
    "blocked_ip",
    [
        "127.0.0.1",
        "127.255.255.254",
        "::1",
        "[::1]",
        "10.0.0.1",
        "10.255.255.255",
        "172.16.0.1",
        "172.31.255.254",
        "192.168.1.1",
        "169.254.169.254",
        "169.254.0.1",
        "fe80::1",
        "fc00::1",
        "fd12:3456:789a::1",
        "100.64.0.1",
        "100.127.255.254",
        "224.0.0.1",
        "ff02::1",
        "0.0.0.0",
        "::",
        "::ffff:169.254.169.254",
        "::ffff:127.0.0.1",
        "::ffff:10.0.0.1",
        "::ffff:8.8.8.8",
        "fe80::1%eth0",
        "not-an-ip",
        "192.0.2.1",
        "198.18.0.1",
        "198.19.255.254",
        "198.51.100.1",
        "203.0.113.1",
    ],
)
def test_blocked_ips_rejected(blocked_ip: str) -> None:
    assert is_public_ip(blocked_ip) is False
    with pytest.raises(SSRFBlockedError):
        validate_ip(blocked_ip)
