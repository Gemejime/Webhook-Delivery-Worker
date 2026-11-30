# Documented APIs & Contracts - RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

This document is the authoritative specification for all operational HTTP endpoints, Pydantic v2 data schemas, Redis Streams/ZSET contracts, and outbound webhook HTTP contracts of the `rag-webhook-delivery-worker` microservice.

> [!IMPORTANT]
> **Continuous Doc API & OpenAPI 3.1 Updates**: This file and `api/openapi/openapi.yaml` MUST be kept synchronized on **every code change or addition**, regardless of how small the modification is.

---

## 1. OpenAPI 3.1 Operational HTTP Specification

### Base URL
`http://localhost:8080` (Internal Kubernetes Pod Probe & Scrape Port; Ingress from external traffic is denied by `NetworkPolicy`)

### Endpoints Overview

| Method | Endpoint | Description | Auth Scope |
| :--- | :--- | :--- | :--- |
| `GET` | `/healthz` | Kubernetes Liveness Probe (event-loop responsiveness) | Internal / Kubelet |
| `GET` | `/ready` | Kubernetes Readiness Probe (checks Redis 7.2 connectivity and graceful drain state) | Internal / Kubelet |
| `GET` | `/metrics` | Prometheus Metrics Scrape Endpoint | Internal / Ops |
| `GET` | `/openapi.yaml` | Raw OpenAPI 3.1 YAML specification | Internal / Ops |
| `GET` | `/docs` | Swagger UI / ReDoc documentation interface | Internal / Ops |

### Detailed Operational Responses
- `GET /healthz` $\rightarrow$ `200 OK` `{"status": "alive"}`
- `GET /ready` $\rightarrow$ `200 OK` `{"status": "ready", "checks": {"redis": "ok"}}` or `503 Service Unavailable` (`{"status": "draining"}` during shutdown, or `{"status": "not_ready", "checks": {"redis": "error"}}`).
- `GET /metrics` $\rightarrow$ Prometheus exposition format (`text/plain; version=0.0.4`).

---

## 2. Pydantic v2 Schema Contracts (`api/schema/`)

### `api/schema/delivery_task.py`
Inbound task consumed from `webhook:delivery:stream` (produced by `rag-notification-dispatch-daemon`):
- `delivery_id` (`str`, UUID/ULID): Unique identifier for idempotency and audit correlation.
- `tenant_id` (`str`): Tenant namespace identifier used for local token-bucket bulkheads and telemetry.
- `target_url` (`AnyHttpUrl`): Destination HTTPS/HTTP webhook URL (resolved and IP-pinned pre-flight).
- `event_type` (`str`): RAG pipeline milestone event name.
- `payload` (`dict[str, Any]`): JSON webhook body serialized deterministically for HMAC-SHA256 signing.
- `signing_secret_ref` (`str`): Reference/key to resolve the tenant HMAC secret *(never logged)*.
- `attempt` (`int`, default `0`, `0 <= attempt <= max_retries`): Current delivery attempt counter.
- `max_retries` (`int`, default `5`): Maximum retry attempts before DLQ routing.
- `trace_id` (`str`): OpenTelemetry correlation trace ID.

### `api/schema/delivery_result.py`
Terminal DLQ record & audit receipt emitted to `webhook:delivery:dlq` and `rag-telemetry-audit-daemon`:
- `delivery_id` (`str`): Correlation ID from `DeliveryTask`.
- `tenant_id` (`str`): Tenant identifier.
- `event_type` (`str`): Pipeline milestone event name.
- `status` (`Literal["success", "retry_scheduled", "dlq_fatal"]`): Outcome classification.
- `http_status` (`int | None`): Downstream HTTP status code (if an HTTP response was received).
- `failure_reason` (`str | None`): Sanitized failure category (`ssrf_blocked`, `response_bomb_64kb`, `redirect_blocked_3xx`, `http_4xx_fatal`, `max_retries_exceeded`, `network_timeout`).
- `attempt` (`int`): Attempt number at termination.
- `timestamp_epoch` (`float`): Unix epoch timestamp of outcome.
- `trace_id` (`str`): OpenTelemetry correlation trace ID.

---

## 3. Outbound Webhook HTTP Dispatch Contract

Every outbound HTTP `POST` dispatched by `rag-webhook-delivery-worker` enforces:
- **Method**: `POST`
- **Redirect Policy**: `follow_redirects=False` (`3xx` responses are treated as terminal failures and routed to DLQ).
- **Response Ceiling**: Hard `64 KB` (`65,536 bytes`) streaming cap; sockets exceeding this limit are severed immediately.
- **Required Headers**:
  - `Content-Type: application/json`
  - `Host: <target_hostname>` (preserved while TCP socket connects directly to pre-validated pinned IP)
  - `X-Signature-256: sha256=<hex_digest>` (HMAC-SHA256 over `<timestamp>.<raw_json_body>`)
  - `X-Timestamp: <unix_epoch_seconds>`
  - `X-Delivery-ID: <delivery_id>`
  - `User-Agent: rag-webhook-delivery-worker/1.0`

---

## 4. Redis 7.2 Streams & ZSET Contracts

| Key | Data Structure | Producer / Consumer | Purpose & Invariants |
| :--- | :--- | :--- | :--- |
| `webhook:delivery:stream` | Redis Stream | `rag-notification-dispatch-daemon` & `delayed_poller` $\rightarrow$ `rag-webhook-delivery-worker` | Primary delivery queue. Workers `XACK` immediately on `2xx`, ZSET reschedule, or DLQ routing to prevent PEL bloat. |
| `webhook:retry:zset` | Redis Sorted Set | `rag-webhook-delivery-worker` $\rightarrow$ `delayed_poller` | Delayed retry queue. Member is serialized `DeliveryTask`; score is `epoch_now + backoff_delay` (exponential backoff with full jitter). Polled via `ZREVRANGEBYSCORE`. |
| `webhook:delivery:dlq` | Redis Stream | `rag-webhook-delivery-worker` | Dead-Letter Queue for `3xx`, fatal `4xx`, SSRF rejections, response bombs, and tasks exhausting `max_retries = 5`. |

---

## 5. Prometheus Telemetry Metrics (`internal/telemetry/metrics.py`)

- `webhook_delivery_attempts_total{status="success|retry_scheduled|dlq_fatal"}` (Counter)
- `webhook_response_bombs_intercepted_total{tenant_id}` (Counter)
- `webhook_ssrf_rejections_total{tenant_id, target_host}` (Counter)
- `webhook_delayed_queue_depth` (Gauge)
- `webhook_active_connections` (Gauge)
