"""Unit tests for HTTP status code and exception classification."""

import httpx
import pytest

from internal.consumer.tenant_bucket import TenantConcurrencyLimitError, TenantRateLimitError
from internal.retry.classifier import classify_exception, classify_status_code
from internal.security.dns_resolver import DNSResolutionError, DNSTimeoutError
from internal.security.ip_filter import SSRFBlockedError
from internal.security.signer import SecretNotFoundError
from internal.transport.response_guard import ResponseBombError


@pytest.mark.parametrize("status_code", [200, 201, 202, 204, 299])
def test_classify_2xx_success(status_code: int) -> None:
    result = classify_status_code(status_code)
    assert result.status == "success"
    assert result.http_status == status_code
    assert result.failure_reason is None


@pytest.mark.parametrize("status_code", [301, 302, 303, 307, 308])
def test_classify_3xx_fatal_redirect(status_code: int) -> None:
    result = classify_status_code(status_code)
    assert result.status == "dlq_fatal"
    assert result.http_status == status_code
    assert result.failure_reason == "redirect_blocked_3xx"


@pytest.mark.parametrize("status_code", [400, 401, 403, 404, 410, 422])
def test_classify_non_retryable_4xx_fatal(status_code: int) -> None:
    result = classify_status_code(status_code)
    assert result.status == "dlq_fatal"
    assert result.http_status == status_code
    assert result.failure_reason == "http_4xx_fatal"


@pytest.mark.parametrize(
    ("status_code", "expected_reason"),
    [
        (408, "http_408_timeout"),
        (429, "http_429_rate_limited"),
        (500, "http_5xx"),
        (502, "http_5xx"),
        (503, "http_5xx"),
        (504, "http_5xx"),
    ],
)
def test_classify_retryable_statuses(status_code: int, expected_reason: str) -> None:
    result = classify_status_code(status_code)
    assert result.status == "retry_scheduled"
    assert result.http_status == status_code
    assert result.failure_reason == expected_reason


@pytest.mark.parametrize(
    ("exc", "expected_status", "expected_reason", "expected_http"),
    [
        (SSRFBlockedError("private ip", reason="private_cidr"), "dlq_fatal", "ssrf_blocked", None),
        (DNSTimeoutError("timed out"), "retry_scheduled", "dns_timeout", None),
        (DNSResolutionError("no records"), "dlq_fatal", "dns_resolution_failed", None),
        (
            ResponseBombError(status_code=200, bytes_read=65537, max_bytes=65536),
            "dlq_fatal",
            "response_bomb_64kb",
            200,
        ),
        (SecretNotFoundError("ref-1"), "dlq_fatal", "secret_not_found", None),
        (httpx.ReadTimeout("timed out"), "retry_scheduled", "network_timeout", None),
        (httpx.ConnectError("conn refused"), "retry_scheduled", "transport_error", None),
        (TenantRateLimitError("t1"), "retry_scheduled", "tenant_rate_limited", None),
        (TenantConcurrencyLimitError("t1"), "retry_scheduled", "tenant_max_inflight", None),
    ],
)
def test_classify_exceptions(
    exc: BaseException,
    expected_status: str,
    expected_reason: str,
    expected_http: int | None,
) -> None:
    result = classify_exception(exc)
    assert result.status == expected_status
    assert result.failure_reason == expected_reason
    assert result.http_status == expected_http
