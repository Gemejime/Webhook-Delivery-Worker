"""Prometheus telemetry metrics for ``rag-webhook-delivery-worker``."""

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

WEBHOOK_DELIVERY_ATTEMPTS_TOTAL = Counter(
    "webhook_delivery_attempts_total",
    "Total outbound webhook delivery attempts by outcome status.",
    labelnames=("status",),
)

WEBHOOK_RESPONSE_BOMBS_INTERCEPTED_TOTAL = Counter(
    "webhook_response_bombs_intercepted_total",
    "Total downstream responses severed for exceeding the 64 KB ceiling.",
)

WEBHOOK_SSRF_REJECTIONS_TOTAL = Counter(
    "webhook_ssrf_rejections_total",
    "Total outbound webhook dispatches rejected due to SSRF IP policy violations.",
    labelnames=("reason",),
)

WEBHOOK_DELAYED_QUEUE_DEPTH = Gauge(
    "webhook_delayed_queue_depth",
    "Current number of tasks waiting in the Redis ZSET delayed retry scheduler.",
)

WEBHOOK_ACTIVE_CONNECTIONS = Gauge(
    "webhook_active_connections",
    "Current number of active in-flight outbound webhook dispatches on this worker.",
)


def render_prometheus_metrics() -> tuple[bytes, str]:
    """Render Prometheus exposition bytes and content-type header."""
    return generate_latest(), CONTENT_TYPE_LATEST
