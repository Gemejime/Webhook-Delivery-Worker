# Code Standards - RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

## General Principles

- **Focused Egress Worker Boundary**: Decouple asynchronous outbound webhook dispatch, SSRF IP pinning, response-bomb protection, and ZSET retry scheduling from notification rule evaluation (`rag-notification-dispatch-daemon`) and tenant URL/secret CRUD (`rag-kb-catalog-service`).
- **Fail-Fast on Policy Violations, Non-Blocking on Retries**: Reject SSRF-violating targets, `3xx` redirects, and `4xx` fatal responses immediately to `webhook:delivery:dlq`. On retryable errors (`408`, `429`, `5xx`, network timeouts), never sleep in-memory—enqueue to `webhook:retry:zset` and `XACK` the primary stream immediately.
- **Root-Cause Focus**: Never mask event-loop blocking or socket leaks with arbitrary `asyncio.sleep` calls; use bounded `httpx.Timeout` / `asyncio.wait_for` deadlines, short-keepalive pools (`keepalive_expiry <= 10s`), and local per-tenant token buckets.

---

## Python 3.12+ & Code Quality Standards

- **Runtime Target**: Python 3.12+ (64-bit) running `uvloop` as the default event loop policy.
- **Linter, Formatter & Typechecker**:
  - Formatter: `ruff format --check .`
  - Linter: `ruff check .`
  - Typechecker: `mypy --strict cmd internal api`
  - Security SAST: `bandit -r cmd internal api -ll`
- **Asynchronous I/O Discipline**:
  - All network, DNS, and Redis operations MUST be non-blocking `async def` functions. Never call blocking `socket.getaddrinfo`, `requests`, or synchronous `redis` clients on the event loop.
  - Keep event-loop lag `< 20 ms` under `>= 2,500` concurrent egress connections.
- **Dependency Injection & Clean Structure**:
  - Wire configuration, Redis pools, DNS resolvers, pinned transports, and telemetry emitters explicitly in `cmd/worker/main.py` and `cmd/delayed_poller/main.py`.
  - Validate all external/queue inputs via Pydantic v2 schemas in `api/schema/`.

---

## SSRF, Transport & Response Guard Invariants

1. **Pre-Flight DNS & CIDR Validation (`internal/security/dns_resolver.py`, `ip_filter.py`)**:
   - Resolve target hostnames once via `aiodns` for both `A` (IPv4) and `AAAA` (IPv6) records.
   - Validate **every** returned IP address without network I/O against blocked CIDRs: loopback (`127.0.0.0/8`, `::1/128`), private networks (RFC 1918), IPv6 unique-local (`fc00::/7`), link-local (`169.254.0.0/16`, `fe80::/10`), multicast (`224.0.0.0/4`, `ff00::/8`), carrier-grade NAT (`100.64.0.0/10`), and IPv4-mapped IPv6 (`::ffff:0:0/96`). Public IPv6 destinations remain eligible, and unit/security tests must include validation cases for `fc00::/7`.
   - If **any** returned record falls within a banned range, reject the entire dispatch immediately as an SSRF violation.
2. **Socket-Level IP Pinning (`internal/transport/pinned_transport.py`)**:
   - Subclass `httpcore.AsyncNetworkBackend` (`connect_tcp`) and wire it into `httpcore.AsyncConnectionPool` (or `httpx.AsyncHTTPTransport` backed by a custom `httpcore.AsyncConnectionPool` / `AsyncNetworkBackend`) to dial the pre-validated IP address directly while preserving the original hostname for TLS SNI (`server_hostname`), certificate verification, connection pool keys, and the HTTP `Host` header (never rewrite the request URL to the raw IP).
   - Always configure `follow_redirects=False`.
3. **Short-Keepalive Connection Pool (`internal/transport/client_pool.py`)**:
   - Configure `keepalive_expiry <= 10.0` seconds to bound idle file descriptors and prevent stale socket accumulation.
4. **Bounded Streaming Response Guard (`internal/transport/response_guard.py`)**:
   - Stream response bodies in bounded chunks and immediately close/sever the underlying TCP socket as soon as `bytes_read > 65536` (`64 KB`).

---

## Signing, Bulkheads & Retry Invariants

1. **HMAC-SHA256 Signing (`internal/security/signer.py`)**:
   - Resolve `signing_secret_ref` from local mounted/cached secret storage (never via pod-to-pod HTTP), compute deterministic hex digests over `<timestamp>.<payload_bytes>`, and inject `X-Signature-256`, `X-Timestamp`, and `X-Delivery-ID` within `P99 <= 0.5 ms`.
2. **Local Tenant Token Buckets & In-Flight Concurrency (`internal/consumer/tenant_bucket.py`)**:
   - Enforce both per-tenant admission-rate limits via token buckets (default `TENANT_BUCKET_CAPACITY = 50`, `TENANT_BUCKET_REFILL_RATE = 25.0` tokens/s, owned by `internal/config/settings.py`) and separate per-tenant in-flight concurrency limits (default `TENANT_MAX_INFLIGHT = 25`, owned by `internal/config/settings.py`) so a single slow tenant cannot starve other tenants or exhaust pod file descriptors.
   - Acquire an in-flight slot before dispatch and release it unconditionally on success, failure, and task cancellation (`try ... finally`).
3. **Exponential Backoff with Full Jitter (`internal/retry/backoff.py`)**:
   - Initial delivery starts at `attempt = 0`. On retryable failure, if `attempt < max_retries` (`max_retries = 5`), increment `attempt += 1` (`1 <= attempt <= max_retries`) and compute delay in `[0, min(M, B * 2^attempt)]` with defaults `B = 1.0`s (`BACKOFF_BASE_SECONDS`) and `M = 60.0`s (`BACKOFF_MAX_SECONDS`), with zero negative values.
4. **Status Classification (`internal/retry/classifier.py`)**:
   - **Success**: `200 <= status < 300`.
   - **Fatal (Immediate DLQ)**: `3xx` redirects, `400`, `401`, `403`, `404`, `410`, and all other non-retryable `4xx` / unexpected status codes.
   - **Retryable (Schedule ZSET)**: `408`, `429`, `5xx`, and network/read timeouts.

---

## Secured Logging Invariants

- **Structured JSON Logging**: All logs must be emitted as machine-parseable JSON lines (`structlog` / JSON `logging`). Never use `print()` in `cmd/`, `internal/`, or `api/`.
- **Mandatory Correlation IDs**: Include `trace_id`, `delivery_id`, `tenant_id`, `attempt`, and `duration_ms` where applicable.
- **Strict Redaction**:
  - Never log `Authorization` headers, HMAC signing secrets, raw `X-Signature-256` secret material, Redis passwords, or internal DSNs.
  - Never log unredacted tenant PII/PHI from webhook payloads.
  - Sanitize exception details before emitting DLQ/audit records.

---

## Doc API & OpenAPI Mandatory Maintenance

- **Continuous Synchronization**: Whenever any endpoint, Pydantic schema, Redis Stream/ZSET contract, outbound header, or metric is added or modified—no matter how small—[`.ai/doc-api.md`](doc-api.md) and `api/openapi/openapi.yaml` **MUST** be updated immediately in the same change step.

---

## Git Commit Standards

- **Git Commit Frequency**: Commit code as you build. Every working session or phase must contain **at least two git commits**.
- **Conventional Commit Patterns**: All git commit messages must strictly adhere to the following prefixes:
  - `feat:` for new features 
  - `fix:` for bug fixes
  - `refactor:` for code refactoring
  - `docs:` for documentation updates
  - `tests:` for tests addition and modification
  - `chore:` for maintenance tasks and environment setup
