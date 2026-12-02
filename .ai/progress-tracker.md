# Progress Tracker & Implementation Roadmap - RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

## 1. Calibrated Implementation Phases

This roadmap tracks the implementation milestones detailed in `tasks/RAG Webhook Delivery Worker Plan.pdf`:

| Phase | Focus Area | Deliverables & Exit Gates | Status |
| :--- | :--- | :--- | :--- |
| **Phase 0: Repository & AI Spec Alignment** | Governance, CI/CD & Contracts | - `.gitignore` excluding `tasks/`, and GitHub Actions CI (`lint-and-typecheck`, `security-and-logging-audit`, `OpenAPI 3.1 & Doc API Contract Sync`, `test-suites`).<br>- Updated `.ai.md`, `.ai/*`, and `GEMINI.md` aligned with `rag-webhook-delivery-worker` and `Production Grade Backend Concepts.pdf`. | Completed |
| **Phase 1: Ingestion & Socket-Level SSRF** | Queue Handshake & Socket Pinning | - `pyproject.toml`, `Makefile`, `api/openapi/openapi.yaml`, `api/schema/{delivery_task,delivery_result}.py`, `internal/config/settings.py`.<br>- `internal/consumer/stream_consumer.py` (Redis Streams consumer; immediate `XACK` on reschedule pending Phase 3) & `tenant_bucket.py` (local token-bucket bulkhead).<br>- `internal/security/{ip_filter,dns_resolver}.py` + `internal/transport/pinned_transport.py` (custom `httpcore` socket dialer pinning pre-validated IPs, blocking RFC 1918/loopback/link-local/multicast/CGNAT/IPv4-mapped IPv6). | Completed |
| **Phase 2: Transport Engine & Response Guards** | Egress & Payload Protection | - `internal/transport/client_pool.py` (async HTTP pool with `keepalive_expiry <= 10s`, `follow_redirects=False`).<br>- `internal/transport/response_guard.py` (streaming response reader with hard 64 KB truncation/disconnect safeguard).<br>- `internal/security/signer.py` (HMAC-SHA256 `X-Signature-256`, `X-Timestamp`, `X-Delivery-ID` engine, P99 <= 0.5ms). | Completed |
| **Phase 3: Delayed Retries & DLQ Routing** | ZSET Scheduler & Fault Handling | - `internal/retry/{zset_scheduler,backoff,classifier}.py` (ZSET `score=epoch_retry_ts`, full jitter exponential backoff with `B=1.0s`/`M=60.0s`, 4xx/3xx fatal vs. 408/429/5xx retryable) & immediate `XACK` on reschedule.<br>- `cmd/delayed_poller/main.py` (atomic Lua `ZRANGEBYSCORE` + `ZREM` + `XADD` poller) & `internal/dlq/publisher.py` (`webhook:delivery:dlq` + `webhook:audit:stream` receipt for `rag-telemetry-audit-daemon`).<br>- `cmd/worker/main.py` (`uvloop` + `FastAPI`/`uvicorn` `:8080` probes `/healthz`, `/ready`, `/metrics`, `/openapi.yaml`, `/docs`) & `internal/telemetry/{metrics,tracer}.py`. | Completed |
| **Phase 4: Chaos Hardening & Egress DMZ Rollout** | Penetration Testing & Soak | - `test/unit/`, `test/security/` (DNS rebinding TOCTOU, dual-stack A/AAAA spoofing, 3xx redirect trapping), `test/integration/` (Testcontainers Redis 7.2), `test/chaos/` (2,500 slowloris connections, >1 GB response bombs, 48h zero-leak soak).<br>- `deployments/docker/Dockerfile` (multi-stage Python distroless) & `deployments/helm/` (`IMDSv2 HttpPutResponseHopLimit=1`, `NetworkPolicy` blocking RFC 1918, KEDA `ScaledObject` 3–24 replicas, 500m/2000m CPU, 512Mi/1.5Gi RAM). | Completed |

---

## 2. Architecture Decision Records (ADRs)

- **ADR-001: Socket-Level IP Pinning over Simple Name Resolution**: Mandates replacing hostname connection targets with pre-validated IP sockets inside `httpx.AsyncHTTPTransport` backed by `httpcore.AsyncConnectionPool` and a custom `httpcore.AsyncNetworkBackend` to completely neutralize DNS rebinding (TOCTOU) attacks.
- **ADR-002: Bounded Streaming Response Readers**: Mandates a hard 64 KB cap on downstream HTTP response consumption, preventing memory exhaustion attacks caused by response bombs or infinite chunked streams.
- **ADR-003: Redis ZSET Delayed Retry Architecture**: Mandates routing retry tasks into a Redis Sorted Set (`webhook:retry:zset`) indexed by Unix epoch retry timestamps, preventing consumer group PEL bloat and eliminating in-memory sleep pauses.
- **ADR-004: Local Tenant Token Bulkheads over Distributed Locks**: Replaces high-overhead distributed network semaphores with in-memory worker token buckets to eliminate round-trip latency overhead.
- **ADR-005: Defense-in-Depth IMDSv2 Hardening**: Enforces host-level AWS IMDSv2 hop limits (`HttpPutResponseHopLimit=1`) and Kubernetes `NetworkPolicy` rules to block internal VPC traversal even in the event of application-level validation defects.

---

## 3. Operational Runbooks

### Runbook 1: Delayed Retry Queue Spikes
1. Inspect `webhook_delayed_queue_depth` in Prometheus.
2. If the delayed queue grows rapidly, inspect `webhook_delivery_attempts_total{status="retry_scheduled"}` and `dlq_fatal`, and query structured JSON logs grouped by target domain/host.
3. Verify that the `delayed_poller` Deployment is transitioning due items (atomic Lua `ZRANGEBYSCORE` + `ZREM`) back to `webhook:delivery:stream` without lag.

### Runbook 2: Response Truncation & Socket Kills
1. Query `webhook_response_bombs_intercepted_total` and inspect structured JSON logs by `tenant_id`.
2. Identify whether a customer endpoint is returning large debug dumps or intentionally bloated files.
3. Confirm that the socket disconnect triggered and container RSS memory stayed within its normal baseline (512 MiB / 1.5 GiB).

### Runbook 3: Investigating SSRF Rejections
1. Query `webhook_ssrf_rejections_total` by `reason` and inspect structured JSON logs for `target_host` and `tenant_id`.
2. If legitimate domains are rejected, verify whether the external hostname resolved to mixed IPv4/IPv6 records where one entry violates public IP policies.
3. Enforce the zero-tolerance policy on RFC 1918 targets; never modify CIDR blocklists without formal architecture approval.

---

## 4. Git Commit Standards

- **Git Commit Frequency**: Commit code as you build. Every working session or phase must contain **at least two git commits**.
- **Conventional Commit Patterns**: All git commit messages must strictly adhere to the following prefixes:
  - `feat:` for new features 
  - `fix:` for bug fixes
  - `refactor:` for code refactoring
  - `docs:` for documentation updates
  - `tests:` for tests addition and modification
  - `chore:` for maintenance tasks and environment setup
