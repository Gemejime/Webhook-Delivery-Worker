# Phase 3 Implementation Plan: Delayed Retries & DLQ Routing

## 1. Goal
Implement **Phase 3: Delayed Retries & DLQ Routing** for `rag-webhook-delivery-worker` as specified in [`.ai/progress-tracker.md`](../.ai/progress-tracker.md), [`.ai/architecture.md`](../.ai/architecture.md), [`.ai/code-standards.md`](../.ai/code-standards.md), [`.ai/doc-api.md`](../.ai/doc-api.md), [`.ai/security.md`](../.ai/security.md), and `tasks/RAG Webhook Delivery Worker Plan.pdf`.

## 2. Deliverables & Files

1. **Configuration Extensions (`internal/config/settings.py`)**:
   - Verify/update operational HTTP server & poller settings (already scaffolded in `settings.py`):
     - Update `HTTP_HOST: str = "0.0.0.0"` (`# nosec B104` for internal pod probe/scrape bind address; currently `"127.0.0.1"`).
     - Keep `HTTP_PORT: int = Field(default=8080, ge=1, le=65535)`, `POLLER_INTERVAL_SECONDS: float = Field(default=0.5, gt=0.0)`, `POLLER_BATCH_SIZE: int = Field(default=100, ge=1, le=1000)`, and `SHUTDOWN_DRAIN_SECONDS: float = Field(default=15.0, gt=0.0)`.

2. **Retry Engine (`internal/retry/`)**:
   - `internal/retry/backoff.py`:
     - `compute_backoff_delay(attempt: int, *, base_seconds: float = 1.0, max_seconds: float = 60.0) -> float`
     - Enforces `attempt >= 1`, `base_seconds > 0`, `max_seconds > 0`, and computes full jitter in `[0.0, min(max_seconds, base_seconds * (2 ** attempt))]` using `random.SystemRandom().uniform(...)` (or `secrets`-backed RNG so Bandit B311 is satisfied).
   - `internal/retry/classifier.py`:
     - `FailureCategory` / `DeliveryOutcome` classification:
       - `200 <= status < 300` -> `success`
       - `300 <= status < 400` -> `dlq_fatal` (`redirect_blocked_3xx`)
       - `status in (408, 429)` or `500 <= status < 600` -> `retry_scheduled` (`http_408_timeout`, `http_429_rate_limited`, `http_5xx`)
       - All other `4xx` / unexpected status codes -> `dlq_fatal` (`http_4xx_fatal`)
       - Exceptions: `SSRFBlockedError` (`internal.security.ip_filter`) / `DNSResolutionError` (`internal.security.dns_resolver`) -> `dlq_fatal` (`ssrf_blocked`); `ResponseBombError` (`internal.transport.response_guard`) -> `dlq_fatal` (`response_bomb_64kb`); `SecretNotFoundError` (`internal.security.signer`) -> `dlq_fatal` (`secret_not_found`); `httpx.TimeoutException` / `httpx.TransportError` -> `retry_scheduled` (`network_timeout` / `transport_error`).
   - `internal/retry/zset_scheduler.py`:
     - `ZSetRetryScheduler`: Increments `next_attempt = task.attempt + 1` (validating `next_attempt <= task.max_retries` so re-ingested tasks never fail `DeliveryTask.validate_attempt_bounds`), computes `backoff_delay`, serializes `DeliveryTask.model_copy(update={"attempt": next_attempt}).model_dump_json()`, and calls `ZADD webhook:retry:zset {serialized_task: epoch_now + backoff_delay}`.
     - Also provide a helper (or `reschedule_throttled(task, delay_seconds)`) to re-enqueue `TenantBulkheadError`-throttled tasks into `webhook:retry:zset` without burning `attempt` count.

3. **DLQ & Audit Publisher (`internal/dlq/publisher.py`)**:
   - `DLQPublisher`:
     - `publish_dlq(result: DeliveryResult, task: DeliveryTask) -> str`: Writes sanitized `DeliveryResult` (intentionally omitting raw `payload` PII/secrets per `.ai/doc-api.md` and `GEMINI.md`) to `webhook:delivery:dlq` via `XADD`, and emits the corresponding terminal audit receipt to `webhook:audit:stream` for `rag-telemetry-audit-daemon` (callers must NOT also call `publish_audit` for the same DLQ event).
     - `publish_audit(result: DeliveryResult) -> str`: Writes `success` / `retry_scheduled` audit receipts (`DeliveryResult`) to `webhook:audit:stream` via `XADD`.

4. **Telemetry & Tracing (`internal/telemetry/metrics.py`, `internal/telemetry/tracer.py`)**:
   - `internal/telemetry/metrics.py`:
     - `webhook_delivery_attempts_total` (`Counter`, labels: `["status"]` where `status` in `success | retry_scheduled | dlq_fatal`)
     - `webhook_response_bombs_intercepted_total` (`Counter`)
     - `webhook_ssrf_rejections_total` (`Counter`, labels: `["reason"]`)
     - `webhook_delayed_queue_depth` (`Gauge` — refreshed by the worker via `ZCARD webhook:retry:zset` on `/metrics` scrape or periodic loop so the metric is accurate even when `delayed_poller` runs as a separate process)
     - `webhook_active_connections` (`Gauge`)
     - Helper `render_metrics() -> bytes` using `prometheus_client.generate_latest()`.
   - `internal/telemetry/tracer.py`:
     - OpenTelemetry `Tracer` setup (`configure_tracing(service_name: str)`) and `get_tracer(name: str)` helper with safe no-op fallback if no exporter is configured.

5. **Delayed Poller (`cmd/delayed_poller/main.py`)**:
   - `DelayedRetryPoller`: Executes a single Redis Lua script (`KEYS = [retry_zset_key, stream_key]`) that selects due members via `ZRANGEBYSCORE KEYS[1] -inf ARGV[1] LIMIT 0 ARGV[2]`, writes due members to the stream via `XADD KEYS[2] * task <member>` (matching `StreamConsumer.parse_stream_message()`'s `"task"` envelope) **before** removing them from the retry ZSET via `ZREM`. An `XADD` failure leaves members available in the ZSET for a later poll, while partial writes may result in duplicate deliveries.
   - `main()` entrypoint with `uvloop` (on non-Windows), graceful `SIGINT`/`SIGTERM` shutdown, and structured JSON logging.

6. **Worker Entrypoint & Delivery Orchestrator (`cmd/worker/main.py`)**:
   - `WebhookDeliveryHandler` (implements `DeliveryHandler` protocol from `StreamConsumer`):
     - Acquires per-tenant bulkhead via `TenantBucketManager.acquire(task.tenant_id)`. On `TenantBulkheadError` (`TenantRateLimitError` / `TenantConcurrencyLimitError`), immediately reschedules to `ZSetRetryScheduler` with short jittered delay (without burning `attempt`) and returns so `StreamConsumer` `XACK`s immediately with zero head-of-line blocking.
     - Signs payload (`WebhookSigner`); catches `SecretNotFoundError` and routes to `DLQPublisher.publish_dlq(..., failure_reason="secret_not_found")`.
     - Dispatches via `WebhookClientPool.post_webhook(...)` (pinned IP + `follow_redirects=False` + 64 KB `response_guard`), wrapping the call in `try ... finally` to increment/decrement `webhook_active_connections`.
     - Classifies outcome; increments `webhook_ssrf_rejections_total` on `SSRFBlockedError`, `webhook_response_bombs_intercepted_total` on `ResponseBombError`, and `webhook_delivery_attempts_total` on every outcome.
     - On `2xx` emits `success` metric & `publish_audit`; on retryable error (`attempt < max_retries`) schedules into `ZSetRetryScheduler` & `publish_audit` (or routes to `DLQPublisher.publish_dlq` with `max_retries_exceeded` if exhausted); on fatal error routes to `DLQPublisher.publish_dlq`.
     - `StreamConsumer` immediately `XACK`s the primary stream message upon `handle()` completion.
   - FastAPI operational app on `:8080`:
     - `GET /healthz` -> `200 {"status": "alive"}`
     - `GET /ready` -> `200 {"status": "ready", "checks": {"redis": "ok"}}` or `503` (`{"status": "draining"}` / `{"status": "not_ready", "checks": {"redis": "error"}}`)
     - `GET /metrics` -> Updates `webhook_delayed_queue_depth` from `ZCARD webhook:retry:zset` and returns Prometheus exposition text
     - `GET /openapi.yaml` -> Raw `api/openapi/openapi.yaml`
     - `GET /docs` -> Swagger UI
   - `main()` entrypoint configuring `uvloop`, structured logging, OpenTelemetry, Redis pool, `WebhookClientPool`, `StreamConsumer`, and `uvicorn` server with graceful `SIGINT`/`SIGTERM` drain (`asyncio.wait_for(consumer.drain(), timeout=settings.SHUTDOWN_DRAIN_SECONDS)`).

7. **Tests (`test/unit/` & `test/integration/`)**:
   - `test/unit/test_backoff.py`: Bounds `[0, min(M, B * 2^attempt)]` for `1 <= attempt <= 5`, invalid attempt/parameter validation, non-negative jitter.
   - `test/unit/test_classifier.py`: `2xx` success, `3xx` fatal redirect, `400/401/403/404/410` fatal `4xx`, `408/429/5xx` retryable, `SSRFBlockedError` / `DNSResolutionError` / `ResponseBombError` / `SecretNotFoundError` / timeout exception classification.
   - `test/unit/test_zset_scheduler.py`: Attempt increment, `attempt > max_retries` guard, score calculation `epoch_now + backoff_delay`, `ZADD` payload serialization, throttled reschedule without attempt increment.
   - `test/unit/test_dlq_publisher.py`: `webhook:delivery:dlq` and `webhook:audit:stream` `XADD` payloads, sanitized failure reasons, no raw payload PII/secrets.
   - `test/unit/test_delayed_poller.py`: Atomic Lua `ZRANGEBYSCORE` + `ZREM` + `XADD` (`task` field) script invocation, empty ZSET handling.
   - `test/unit/test_worker_handler.py`: End-to-end `WebhookDeliveryHandler` orchestration (`2xx`, `503` retry, exhausted retries -> DLQ, `3xx` -> DLQ, `SSRFBlockedError` -> DLQ + metric, `ResponseBombError` -> DLQ + metric, `SecretNotFoundError` -> DLQ, `TenantBulkheadError` -> reschedule without attempt burn) + FastAPI `/healthz`, `/ready`, `/metrics`, `/openapi.yaml`, `/docs` tests.
   - `test/integration/test_retry_dlq_pipeline.py` (Testcontainers Redis 7.2 + mock HTTP server, run when Docker is available): Real Redis Lua poller round-trip, immediate `XACK`, ZSET -> Stream re-enqueue, and DLQ/audit stream persistence.

8. **Documentation & Contract Synchronization**:
   - Update `.ai/doc-api.md` and `api/openapi/openapi.yaml` if any endpoints, schemas, failure reasons, or metrics are refined.
   - Update `.ai/progress-tracker.md` upon Phase 3 completion.

## 3. Security & Verification Gates
- `ruff format --check .` and `ruff check .`
- `mypy --strict cmd internal api`
- `bandit -r cmd internal api -ll`
- Secured-logging & SSRF invariant audit (no `print()`, no `follow_redirects=True`, no secret/auth header logging)
- OpenAPI 3.1 validation (`openapi-spec-validator`)
- `pytest test/unit test/security -v`
- At least 2 conventional git commits during Phase 3.
