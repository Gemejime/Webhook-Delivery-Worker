# GEMINI.md — RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

This repository implements **`rag-webhook-delivery-worker`**, a horizontally autoscaling Python 3.12+ (`uvloop`) egress DMZ microservice that consumes outbound webhook tasks from Redis Streams, enforces socket-level SSRF IP pinning, signs payloads with HMAC-SHA256, caps downstream responses at 64 KB, and schedules non-blocking delayed retries via Redis Sorted Sets.

---

## Authoritative Context & Documentation References

Before planning, writing, or modifying any code, read and follow the instructions in:

- **Agent Persona & Execution Protocol**: [`.ai/agents.md`](.ai/agents.md)
- **Application Building Context**: [`.ai.md`](.ai.md)
- **AI Specification & Context Directory ([`.ai/`](.ai/))**:
  - [`.ai/project-overview.md`](.ai/project-overview.md) — Product definition, egress DMZ delivery pipeline, strategic objectives, SLOs/SLIs, and scope boundaries.
  - [`.ai/architecture.md`](.ai/architecture.md) — Production-grade 5-layer backend architecture, Python 3.12+ / `uvloop` stack, folder structure, and observability matrix.
  - [`.ai/doc-api.md`](.ai/doc-api.md) — Documented APIs, OpenAPI 3.1 operational endpoints, Pydantic v2 schemas, Redis Streams/ZSET contracts, and outbound webhook headers.
  - [`.ai/code-standards.md`](.ai/code-standards.md) — Async Python conventions, `aiodns` + `httpcore` socket IP pinning, 64 KB `response_guard`, local tenant token buckets, and backoff math.
  - [`.ai/security.md`](.ai/security.md) — SSRF/DNS-rebinding threat model, `follow_redirects=False`, AWS IMDSv2 `HttpPutResponseHopLimit=1`, Kubernetes `NetworkPolicy`, and secured logging invariants.
  - [`.ai/ai-workflow-rules.md`](.ai/ai-workflow-rules.md) — Spec-driven workflow, human-in-the-loop rules, and pre-commit verification checklist.
  - [`.ai/progress-tracker.md`](.ai/progress-tracker.md) — Calibrated implementation phases, ADRs (ADR-001 to ADR-005), and operational runbooks.

---

## Non-Negotiable Engineering Invariants

1. **Continuous Doc API & OpenAPI 3.1 Maintenance**:
   - [`.ai/doc-api.md`](.ai/doc-api.md) and `api/openapi/openapi.yaml` MUST be updated on **every code change or addition**, no matter how small, whenever any endpoint, Pydantic schema, Redis Stream/ZSET contract, outbound header, or metric is created or modified.
2. **Secured Logging**:
   - All logs must be structured JSON (`structlog` / JSON `logging`) with correlation metadata (`trace_id`, `delivery_id`, `tenant_id`, `attempt`, `status_code`, `duration_ms`).
   - Strictly redact `Authorization` headers, HMAC signing secrets, `signing_secret_ref` resolved values, Redis credentials, internal DSNs/paths, and tenant PII/PHI. Never use `print()`.
3. **Socket-Level SSRF & Redirect Defenses**:
   - Resolve hostnames once via `aiodns`, validate every A/AAAA record against blocked CIDRs (RFC 1918, loopback, link-local, multicast, CGNAT, IPv4-mapped IPv6), and dial the pinned IP directly via `httpx.AsyncHTTPTransport` backed by `httpcore.AsyncConnectionPool` and a custom `httpcore.AsyncNetworkBackend` while preserving TLS SNI and `Host`.
   - Always enforce `follow_redirects=False` and route `3xx` responses to `webhook:delivery:dlq`.
4. **64 KB Response Bomb Guard & Non-Blocking Retries**:
   - Enforce a hard `64 KB` (`65,536 bytes`) streaming response cap in `response_guard.py` with immediate TCP socket disconnect on violation.
   - Immediately `XACK` `webhook:delivery:stream` when rescheduling retryable failures (`408`, `429`, `5xx`, timeout) to `webhook:retry:zset` or routing terminal failures to `webhook:delivery:dlq`.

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
