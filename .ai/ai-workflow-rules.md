# AI Workflow Rules - RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

## Development Approach

Build this microservice incrementally following a spec-driven workflow:
- The version-controlled specification and context files in [`.ai/`](.) define system invariants, data structures, and operational boundaries (local planning PDFs in `tasks/` are gitignored and distilled into `.ai/`).
- Adhere strictly to the 5-layer backend architecture documented in [`.ai/architecture.md`](architecture.md) and the system boundaries in [`.ai/project-overview.md`](project-overview.md).
- Implement against [`.ai/doc-api.md`](doc-api.md), [`.ai/code-standards.md`](code-standards.md), [`.ai/security.md`](security.md), and [`.ai/progress-tracker.md`](progress-tracker.md) without inferring undocumented dependencies or deviating from architectural decision records (ADR-001 through ADR-005).

---

## Human-in-the-Loop Rules

- **Plan First**: Write the implementation plan in the `prompt/` directory (e.g., `prompt/<feature-or-phase>.md`) before making substantial code changes, and await confirmation when requirements are ambiguous.
- **Ambiguity Escalation**: Calibrated defaults are documented in [`.ai/code-standards.md`](code-standards.md) and [`.ai/doc-api.md`](doc-api.md) (`webhook:delivery:stream` / `rag-webhook-delivery-workers`, `B=1.0s`, `M=60.0s`, `TENANT_BUCKET_CAPACITY=50`, `TENANT_BUCKET_REFILL_RATE=25.0`, KEDA `3..24` replicas at pending lag `100`). If a task introduces new environment-specific thresholds or overrides not covered there, prompt for clarification before proceeding.
- **Destructive Action Guards**: Always request human confirmation before running destructive operations, breaking published Pydantic/OpenAPI schemas, or removing production Helm/NetworkPolicy manifests.
- **Demonstrate & Verify**: Provide clear verification steps, unit/security/integration test output, and linting/typecheck results after completing any unit.

---

## Non-Negotiable Invariants

1. **Continuous Doc API & OpenAPI Maintenance**: [`.ai/doc-api.md`](doc-api.md) and `api/openapi/openapi.yaml` MUST be updated on **every code change or addition**, regardless of how small the modification is, whenever any endpoint, Pydantic schema, Redis Stream/ZSET contract, outbound header, or metric changes.
2. **Secured Logging**: All logs emitted by `rag-webhook-delivery-worker` must be structured JSON. Strictly redact `Authorization` headers, HMAC signing secrets, Redis credentials, internal DSNs, and tenant PII/PHI before emission. Never use `print()`.
3. **Socket-Level SSRF & Redirect Prevention**: Always resolve via `aiodns`, validate all A/AAAA records against forbidden CIDRs, dial the pinned IP via `httpx.AsyncHTTPTransport` backed by `httpcore.AsyncConnectionPool` and a custom `httpcore.AsyncNetworkBackend`, and set `follow_redirects=False`.
4. **64 KB Response Bomb Guard**: Always read responses via `response_guard.py` and sever the TCP socket immediately if `bytes_read > 65536`.
5. **Non-Blocking ZSET Retries**: Immediately `XACK` `webhook:delivery:stream` when rescheduling to `webhook:retry:zset` or routing to `webhook:delivery:dlq`.
6. **Git Commit Standards**:
   - **Git Commit Frequency**: Commit code as you build. Every working session or phase must contain **at least two git commits**.
   - **Conventional Commit Patterns**: All git commit messages must strictly adhere to the following prefixes:
     - `feat:` for new features 
     - `fix:` for bug fixes
     - `refactor:` for code refactoring
     - `docs:` for documentation updates
     - `tests:` for tests addition and modification
     - `chore:` for maintenance tasks and environment setup
7. **Quality Gates**: `ruff format --check .`, `ruff check .`, `mypy --strict`, `bandit`, and `pytest` must pass cleanly before any commit.

---

## Pre-Commit Verification Checklist

Before committing code, submitting changes, or marking a task complete:

1. **Formatting & Linting**: Run `ruff format --check .` and `ruff check .`.
2. **Type Checking**: Run `mypy --strict cmd internal api`.
3. **Security & Secured Logging Audit**: Run `bandit -r cmd internal api -ll`, verify `follow_redirects=False`, and verify no `print()`, HMAC secrets, auth headers, credentials, or PII are logged.
4. **Automated Tests**: Ensure unit, security (SSRF/DNS rebinding/redirect trap), and integration tests pass (`pytest`).
5. **Doc API & OpenAPI Sync**: Confirm [`.ai/doc-api.md`](doc-api.md) and `api/openapi/openapi.yaml` reflect any new or modified endpoints, schemas, streams, headers, or metrics.
6. **Progress Tracker**: Update [`.ai/progress-tracker.md`](progress-tracker.md) with session notes and completed items.
