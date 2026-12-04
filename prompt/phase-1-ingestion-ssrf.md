# Phase 1 Implementation Plan: Ingestion & Socket-Level SSRF

## 1. Goal
Implement **Phase 1: Ingestion & Socket-Level SSRF** for `rag-webhook-delivery-worker` as specified in [`.ai/progress-tracker.md`](../.ai/progress-tracker.md), [`.ai/architecture.md`](../.ai/architecture.md), [`.ai/code-standards.md`](../.ai/code-standards.md), [`.ai/doc-api.md`](../.ai/doc-api.md), and [`.ai/security.md`](../.ai/security.md).

## 2. Deliverables & Files
1. **Project & Contract Scaffolding**:
   - Preserve and verify existing Phase 0 [`pyproject.toml`](../pyproject.toml) and [`Makefile`](../Makefile) (do not overwrite existing tool configs or targets); create required `__init__.py` package files under `api/`, `internal/`, and `test/`.
   - `api/openapi/openapi.yaml`: OpenAPI 3.1.0 specification for `/healthz`, `/ready`, `/metrics`, `/openapi.yaml`, `/docs`, `DeliveryTask`, and `DeliveryResult` (HTTP server implementation is deferred to Phase 3).
   - `api/schema/delivery_task.py` & `api/schema/delivery_result.py`: Strict Pydantic v2 models (`ConfigDict(extra="forbid")`, `0 <= attempt <= max_retries`).
   - `internal/config/settings.py`: 12-factor `pydantic-settings` configuration with calibrated defaults (`STREAM_KEY="webhook:delivery:stream"`, `CONSUMER_GROUP="rag-webhook-delivery-workers"`, `TENANT_BUCKET_CAPACITY=50`, `TENANT_BUCKET_REFILL_RATE=25.0`, `TENANT_MAX_INFLIGHT=25`, `RESPONSE_MAX_BYTES=65536`, `BACKOFF_BASE_SECONDS=1.0`, `BACKOFF_MAX_SECONDS=60.0`, `MAX_RETRIES=5`).
   - `internal/telemetry/logging.py`: Redacted JSON `structlog` configuration (never use `print()`, and avoid forbidden secret identifiers in log calls that would trip CI's logging audit).

2. **SSRF Defense & Socket-Level IP Pinning**:
   - `internal/security/ip_filter.py`: Zero-I/O IPv4/IPv6 explicit CIDR validator blocking loopback (`127.0.0.0/8`, `::1/128`), RFC 1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), IPv6 ULA (`fc00::/7`), link-local (`169.254.0.0/16`, `fe80::/10`), multicast (`224.0.0.0/4`, `ff00::/8`), CGNAT (`100.64.0.0/10`), unspecified (`0.0.0.0/8`, `::/128`), and IPv4-mapped IPv6 (`::ffff:0:0/96`, unwrapping embedded IPv4).
   - `internal/security/dns_resolver.py`: Async `aiodns` resolver that first detects IP literals (`ipaddress.ip_address`) and validates them directly without DNS queries, otherwise queries both `A` and `AAAA` records, validates every returned IP via `ip_filter.py`, and rejects the entire dispatch if any record is blocked.
   - `internal/transport/pinned_transport.py`: Custom `httpcore.AsyncNetworkBackend` (`connect_tcp`) wired into `httpcore.AsyncConnectionPool` / `httpx.AsyncHTTPTransport` that dials pre-validated IPs directly (trying validated candidates in order) while preserving the original hostname for TLS SNI (`server_hostname`), certificate verification, and HTTP `Host` header. Provide an `httpx.AsyncClient` factory/wrapper enforcing `follow_redirects=False`.

3. **Queue Ingestion & Local Bulkheads**:
   - `internal/consumer/tenant_bucket.py`: Per-tenant in-memory token bucket (`capacity=50`, `refill_rate=25.0/s`) + per-tenant in-flight concurrency limiter (`max_inflight=25`) with unconditional `try ... finally` release.
   - `internal/consumer/stream_consumer.py`: Async Redis Streams (`XGROUP CREATE ... MKSTREAM` + `XREADGROUP`) consumer parsing `DeliveryTask` and dispatching each message as a bounded concurrent `asyncio.Task` (preventing cross-tenant head-of-line blocking) into an injected async `DeliveryHandler` protocol (enabling Phase 1 testing before Phase 2/3 transport, retry, and DLQ modules exist), ensuring immediate `XACK` on handler completion/reschedule/DLQ and emitting redacted structured JSON logs.

4. **Tests & Documentation Sync**:
   - `test/unit/test_schemas.py`, `test/unit/test_ip_filter.py`, `test/unit/test_tenant_bucket.py`, `test/unit/test_stream_consumer.py` (using a mocked async Redis client so `make test` runs without Docker).
   - `test/security/test_dns_resolver.py`, `test/security/test_pinned_transport.py` (TOCTOU DNS rebinding, dual-stack A/AAAA spoofing, IP-literal URLs, `fc00::/7`, `::ffff:169.254.169.254`, `follow_redirects=False`).
   - Update `.ai/doc-api.md`, `api/openapi/openapi.yaml`, and `.ai/progress-tracker.md`.

## 3. Security & Verification Gates
- `ruff format --check .` and `ruff check .`
- `mypy --strict cmd internal api` (or `internal api` in Phase 1)
- `bandit -r internal api -ll`
- `openapi-spec-validator api/openapi/openapi.yaml`
- `pytest test/unit test/security -v`
- At least 2 conventional git commits during Phase 1.
