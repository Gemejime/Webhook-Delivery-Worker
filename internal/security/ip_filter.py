"""Zero-I/O IPv4/IPv6 CIDR validator for socket-level SSRF prevention."""

import ipaddress

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address

_BLOCKED_IPV4_NETWORKS: tuple[tuple[ipaddress.IPv4Network, str], ...] = (
    (ipaddress.IPv4Network("0.0.0.0/8"), "unspecified_ipv4"),
    (ipaddress.IPv4Network("10.0.0.0/8"), "rfc1918_private"),
    (ipaddress.IPv4Network("100.64.0.0/10"), "cgnat"),
    (ipaddress.IPv4Network("127.0.0.0/8"), "loopback_ipv4"),
    (ipaddress.IPv4Network("169.254.0.0/16"), "link_local_ipv4"),
    (ipaddress.IPv4Network("172.16.0.0/12"), "rfc1918_private"),
    (ipaddress.IPv4Network("192.0.2.0/24"), "documentation_ipv4"),
    (ipaddress.IPv4Network("192.168.0.0/16"), "rfc1918_private"),
    (ipaddress.IPv4Network("198.18.0.0/15"), "benchmarking_ipv4"),
    (ipaddress.IPv4Network("198.51.100.0/24"), "documentation_ipv4"),
    (ipaddress.IPv4Network("203.0.113.0/24"), "documentation_ipv4"),
    (ipaddress.IPv4Network("224.0.0.0/4"), "multicast_ipv4"),
)

_BLOCKED_IPV6_NETWORKS: tuple[tuple[ipaddress.IPv6Network, str], ...] = (
    (ipaddress.IPv6Network("::/128"), "unspecified_ipv6"),
    (ipaddress.IPv6Network("::1/128"), "loopback_ipv6"),
    (ipaddress.IPv6Network("::ffff:0:0/96"), "ipv4_mapped_ipv6"),
    (ipaddress.IPv6Network("fc00::/7"), "ipv6_ula"),
    (ipaddress.IPv6Network("fe80::/10"), "link_local_ipv6"),
    (ipaddress.IPv6Network("ff00::/8"), "multicast_ipv6"),
)


class SSRFBlockedError(ValueError):
    """Raised when a target IP or hostname violates SSRF network policy."""

    def __init__(self, message: str, *, reason: str = "ssrf_blocked") -> None:
        super().__init__(message)
        self.reason = reason


def _strip_brackets(ip_str: str) -> str:
    stripped = ip_str.strip()
    if stripped.startswith("[") and stripped.endswith("]"):
        return stripped[1:-1]
    return stripped


def _check_ipv4(ip: ipaddress.IPv4Address) -> None:
    for network, reason in _BLOCKED_IPV4_NETWORKS:
        if ip in network:
            raise SSRFBlockedError(
                f"Blocked IPv4 address {ip} in {network} ({reason})",
                reason=reason,
            )


def _check_ipv6(ip: ipaddress.IPv6Address) -> None:
    if ip.ipv4_mapped is not None:
        # Unwrap embedded IPv4 first to surface specific reason (e.g. link_local_ipv4),
        # and also block all ::ffff:0:0/96 mapped addresses.
        _check_ipv4(ip.ipv4_mapped)
        raise SSRFBlockedError(
            f"Blocked IPv4-mapped IPv6 address {ip}",
            reason="ipv4_mapped_ipv6",
        )
    for network, reason in _BLOCKED_IPV6_NETWORKS:
        if ip in network:
            raise SSRFBlockedError(
                f"Blocked IPv6 address {ip} in {network} ({reason})",
                reason=reason,
            )


def validate_ip(ip_str: str) -> IPAddress:
    """Parse and validate an IPv4/IPv6 address against blocked SSRF CIDRs.

    Raises ``SSRFBlockedError`` if the address is malformed, contains an IPv6
    zone identifier, or falls into any blocked CIDR.
    """
    cleaned = _strip_brackets(ip_str)
    if "%" in cleaned:
        raise SSRFBlockedError("IPv6 zone identifiers are not permitted", reason="invalid_ip")

    try:
        parsed: IPAddress = ipaddress.ip_address(cleaned)
    except ValueError as exc:
        raise SSRFBlockedError(f"Invalid IP address: {cleaned}", reason="invalid_ip") from exc

    if isinstance(parsed, ipaddress.IPv4Address):
        _check_ipv4(parsed)
    else:
        _check_ipv6(parsed)

    return parsed


def is_public_ip(ip_str: str) -> bool:
    """Return ``True`` if ``ip_str`` is a valid, non-blocked public IP."""
    try:
        validate_ip(ip_str)
    except SSRFBlockedError:
        return False
    return True
