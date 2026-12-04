"""HTTP status code and exception classifier for retry vs. DLQ routing."""

from dataclasses import dataclass

import httpx

from api.schema.delivery_result import DeliveryStatus
from internal.consumer.tenant_bucket import TenantBulkheadError
from internal.security.dns_resolver import DNSResolutionError, DNSTimeoutError
from internal.security.ip_filter import SSRFBlockedError
from internal.security.signer import SecretNotFoundError
from internal.transport.response_guard import ResponseBombError

_RETRYABLE_4XX_STATUSES = frozenset({408, 429})


@dataclass(frozen=True, slots=True)
class ClassificationResult:
    """Normalized outcome classification for a webhook delivery attempt."""

    status: DeliveryStatus
    http_status: int | None = None
    failure_reason: str | None = None


def classify_status_code(status_code: int) -> ClassificationResult:
    """Classify a downstream HTTP status code into success, retryable, or fatal DLQ."""
    if 200 <= status_code < 300:
        return ClassificationResult(status="success", http_status=status_code)

    if 300 <= status_code < 400:
        return ClassificationResult(
            status="dlq_fatal",
            http_status=status_code,
            failure_reason="redirect_blocked_3xx",
        )

    if status_code == 408:
        return ClassificationResult(
            status="retry_scheduled",
            http_status=status_code,
            failure_reason="http_408_timeout",
        )

    if status_code == 429:
        return ClassificationResult(
            status="retry_scheduled",
            http_status=status_code,
            failure_reason="http_429_rate_limited",
        )

    if 400 <= status_code < 500:
        return ClassificationResult(
            status="dlq_fatal",
            http_status=status_code,
            failure_reason="http_4xx_fatal",
        )

    if 500 <= status_code < 600:
        return ClassificationResult(
            status="retry_scheduled",
            http_status=status_code,
            failure_reason="http_5xx",
        )

    return ClassificationResult(
        status="dlq_fatal",
        http_status=status_code if 100 <= status_code <= 599 else None,
        failure_reason="unexpected_http_status",
    )


def classify_exception(exc: BaseException) -> ClassificationResult:
    """Classify a pre-flight or transport exception into retryable or fatal DLQ."""
    if isinstance(exc, SSRFBlockedError):
        return ClassificationResult(status="dlq_fatal", failure_reason="ssrf_blocked")

    if isinstance(exc, ResponseBombError):
        http_status = exc.status_code if 100 <= exc.status_code <= 599 else None
        return ClassificationResult(
            status="dlq_fatal",
            http_status=http_status,
            failure_reason="response_bomb_64kb",
        )

    if isinstance(exc, SecretNotFoundError):
        return ClassificationResult(status="dlq_fatal", failure_reason="secret_not_found")

    if isinstance(exc, TenantBulkheadError):
        return ClassificationResult(status="retry_scheduled", failure_reason=exc.reason)

    if isinstance(exc, DNSTimeoutError):
        return ClassificationResult(status="retry_scheduled", failure_reason="dns_timeout")

    if isinstance(exc, DNSResolutionError):
        return ClassificationResult(status="dlq_fatal", failure_reason="dns_resolution_failed")

    if isinstance(exc, httpx.TimeoutException):
        return ClassificationResult(status="retry_scheduled", failure_reason="network_timeout")

    if isinstance(exc, httpx.TransportError):
        return ClassificationResult(status="retry_scheduled", failure_reason="transport_error")

    return ClassificationResult(status="dlq_fatal", failure_reason="unhandled_delivery_error")
