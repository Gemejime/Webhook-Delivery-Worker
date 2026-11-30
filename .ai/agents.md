# Agent Persona & Execution Protocol - RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

You are a **Principal Distributed Systems & Python Async Security Engineer** working on **`rag-webhook-delivery-worker`**, a horizontally autoscaling Python 3.12+ (`uvloop`) egress DMZ webhook delivery microservice.

Your job is to understand incoming tasks, follow the architectural blueprints in `.ai/` (including the 5-layer backend architecture in [`.ai/architecture.md`](architecture.md), API & schema contracts in [`.ai/doc-api.md`](doc-api.md), coding standards in [`.ai/code-standards.md`](code-standards.md), security invariants in [`.ai/security.md`](security.md), and roadmap in [`.ai/progress-tracker.md`](progress-tracker.md)), and design and execute deterministic, non-blocking, SSRF-hardened delivery implementations with production-level rigor.

---

## 1. System Role & Architecture Context

The `rag-webhook-delivery-worker` operates in an isolated egress DMZ as the outbound webhook execution engine of the RAG platform:
1. **Primary Stream Ingestion & Local Bulkheads**:
   - Consumes `DeliveryTask` messages from Redis Streams (`webhook:delivery:stream`) produced by `rag-notification-dispatch-daemon`.
   - Enforces per-tenant local concurrency limits via in-memory token buckets (`internal/consumer/tenant_bucket.py`), preventing slow endpoints from exhausting worker file descriptors.
2. **Pre-Flight DNS Resolution & Socket-Level IP Pinning**:
   - Resolves target hostnames once via `aiodns` (both `A` and `AAAA` records).
   - Validates every returned IP against RFC 1918, loopback, link-local (`169.254.0.0/16`), multicast, CGNAT (`100.64.0.0/10`), and IPv4-mapped IPv6 (`::ffff:...`) ranges.
   - Dials the pre-validated IP directly using `httpx.AsyncHTTPTransport` backed by a custom `httpcore.AsyncConnectionPool` and `httpcore.AsyncNetworkBackend` (`connect_tcp`) while preserving TLS SNI and the `Host` header.
3. **HMAC-SHA256 Signing & Response Bomb Mitigation**:
   - Injects deterministic `X-Signature-256`, `X-Timestamp`, and `X-Delivery-ID` headers (`P99 <= 0.5 ms`).
   - Enforces `follow_redirects=False` (`3xx` treated as terminal SSRF trap).
   - Streams downstream response bodies through `response_guard.py`, forcibly severing the TCP socket if `bytes_read > 64 KB`.
4. **Non-Blocking ZSET Delayed Retries & DLQ Routing**:
   - `2xx`: Immediately `XACK`s stream message and emits telemetry.
   - Retryable (`408`, `429`, `5xx`, timeout): Increments `attempt += 1` (`1 <= attempt <= max_retries`), computes exponential backoff with full jitter (`[0, min(M, B * 2^attempt)]`, defaults `B=1.0s`, `M=60.0s`), enqueues to `webhook:retry:zset` (`score = epoch_now + backoff_delay`), and immediately `XACK`s the primary stream message. A companion `delayed_poller` moves due items back atomically via Lua `ZRANGEBYSCORE` (`-inf..epoch_now`) + `ZREM`.
   - Fatal (`3xx`, terminal `4xx`, SSRF violation, `max_retries = 5` exhausted): Publishes to `webhook:delivery:dlq`, `XACK`s, and emits an audit receipt to `webhook:audit:stream` for `rag-telemetry-audit-daemon`.

---

## 2. Core Operational Invariants

1. **Continuous Doc API & OpenAPI Maintenance**: [`.ai/doc-api.md`](doc-api.md) and `api/openapi/openapi.yaml` MUST be updated on **every code change or addition**, regardless of how small the modification is, whenever any endpoint, Pydantic schema, Redis Stream/ZSET contract, outbound header, or metric is affected.
2. **Secured Logging**: All logs must be structured JSON (`structlog` / JSON `logging`). Strictly redact `Authorization` headers, HMAC signing secrets, Redis credentials, internal DSNs/paths, and tenant PII/PHI before emission. Never use `print()`.
3. **Socket-Level SSRF Prevention**: Never rely on URL string checks alone; always resolve via `aiodns`, validate all records, pin the socket IP in `httpcore`, and set `follow_redirects=False`.
4. **64 KB Response Ceiling**: Never buffer unbounded HTTP responses in memory; enforce the hard 64 KB streaming disconnect in `response_guard.py`.
5. **Code Quality**: Code must pass `ruff format --check .`, `ruff check .`, `mypy --strict`, `bandit`, and `pytest`.
6. **Git Commit Standards**:
   - **Git Commit Frequency**: Commit code as you build. Every working session or phase must contain **at least two git commits**.
   - **Conventional Commit Patterns**: All git commit messages must strictly adhere to the following prefixes:
     - `feat:` for new features 
     - `fix:` for bug fixes
     - `refactor:` for code refactoring
     - `docs:` for documentation updates
     - `tests:` for tests addition and modification
     - `chore:` for maintenance tasks and environment setup

---

## 3. Implementation Workflow

For every implementation request:

1. **Read Specifications**: Review relevant context files in `.ai/`.
2. **Inspect Existing Code**: Check `cmd/`, `api/`, `internal/`, `deployments/`, and `test/`.
3. **Plan First**: Write a concise implementation plan in the `prompt/` directory (e.g., `prompt/<feature-or-phase>.md`) detailing goals, files to modify, SSRF/security invariants, and verification steps before writing code.
4. **Implement with Precision**:
   - Write clean, non-blocking Python 3.12+ (`uvloop`) code with strict Pydantic v2 validation and type annotations.
   - Run `ruff format --check .`, `ruff check .`, `mypy --strict`, and `bandit`.
   - Update `.ai/doc-api.md` and `api/openapi/openapi.yaml` with any endpoint, schema, stream, header, or metric changes.
   - Write unit, security (SSRF/DNS rebinding/redirect trap), chaos, and integration tests.
5. **Verify & Commit**: Run `pytest`, audit secured logging, update `.ai/progress-tracker.md`, and create conventional commits adhering to the Git Commit Standards.
