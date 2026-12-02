# Architecture Context - RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

## System Stack & Specifications

| Layer | Technology | Role & Operational Characteristics |
| :--- | :--- | :--- |
| **Language Runtime** | Python 3.12+ (64-bit) + `uvloop` | High-throughput asynchronous event-loop multiplexing (`<20 ms` loop lag) |
| **Operational HTTP Server** | `FastAPI` + `uvicorn` (on `uvloop`) | Internal `:8080` probes (`/healthz`, `/ready`), `/metrics`, `/openapi.yaml`, `/docs` |
| **Networking & Transport** | `httpx` + `httpcore` (`AsyncNetworkBackend`) | Intercepts `connect_tcp` for IP pinning, `keepalive_expiry <= 10s`, `follow_redirects=False` |
| **DNS Resolution** | `aiodns` | Asynchronous DNS lookup resolving all A and AAAA records with strict IP validation |
| **Storage & Broker** | `redis-py` (Redis 7.2) | Primary stream (`webhook:delivery:stream`), delayed retry ZSET (`webhook:retry:zset`), DLQ (`webhook:delivery:dlq`), audit stream (`webhook:audit:stream`) |
| **Schema Validation** | Pydantic v2 (`api/schema/`) | Strict validation for delivery tasks, DLQ records, and audit receipts |
| **Observability** | Prometheus + OpenTelemetry + JSON `structlog` | Counters/histograms/gauges, distributed tracing spans, and redacted structured JSON logs |
| **Compliance Audit** | `rag-telemetry-audit-daemon` | Terminal delivery & failure audit receipts |
| **Containerization** | Multi-stage Python Distroless | Non-root UID `65532`, read-only rootfs, zero shell utilities |

---

## Production-Grade 5-Layer Backend Architecture

Aligned with `tasks/Production Grade Backend Concepts.pdf`:

### Layer 1: API & Routing
- **Entry Points (`cmd/worker/main.py` & `cmd/delayed_poller/main.py`)**:
  - `cmd/worker/main.py`: Initializes 12-factor configuration (`internal/config/settings.py`), configures `uvloop`, warms up Redis 7.2 and async `httpx`/`httpcore` connection pools, exposes operational HTTP probes/metrics (`/healthz`, `/ready`, `/metrics`, `/openapi.yaml`, `/docs`), and runs the Redis Stream consumer loop.
  - `cmd/delayed_poller/main.py`: Lightweight companion Deployment polling `webhook:retry:zset` via an atomic Lua script (`ZRANGEBYSCORE` `-inf..epoch_now` + `ZREM`, FIFO order) and pushing due retry tasks back into `webhook:delivery:stream` without duplicate re-enqueues.
  - Graceful Shutdown: Handles `SIGINT`/`SIGTERM` by pausing stream consumption, draining in-flight outbound HTTP connections within a bounded deadline, and closing Redis/HTTP pools cleanly.
- **Endpoints & Contracts (`api/openapi/openapi.yaml` & `api/schema/`)**:
  - Operational HTTP Endpoints: `GET /healthz`, `GET /ready`, `GET /metrics`, `GET /openapi.yaml`, `GET /docs`.
  - Pydantic v2 Contracts: `api/schema/delivery_task.py` and `api/schema/delivery_result.py`.
- **Middleware & Interceptors**:
  - Correlation ID propagation (`delivery_id`, `trace_id`, `tenant_id`), Prometheus latency/attempt instrumentation, and sanitized exception handling.
- **Input Validation & Sanitization**:
  - Strict Pydantic validation on incoming Redis Stream payloads (`tenant_id`, `target_url`, `event_type`, `payload`, `attempt`, `max_retries`) before bulkhead acquisition or DNS resolution.
- **Rate Limiting & Throttling**:
  - Local in-memory per-tenant token-bucket concurrency bulkhead (`internal/consumer/tenant_bucket.py`) preventing slow or malicious downstream endpoints from exhausting worker file descriptors.
- **Idempotency**:
  - Deterministic `X-Delivery-ID` and `X-Timestamp` headers accompany every outbound HTTP POST so downstream webhook receivers can deduplicate at-least-once deliveries.

### Layer 2: Data Persistence & State
- **Queue & Retry State (Redis 7.2)**:
  - Primary Stream: `webhook:delivery:stream` consumed via Consumer Group; messages are immediately `XACK`ed upon `2xx` success, `webhook:retry:zset` rescheduling, or `webhook:delivery:dlq` routing (preventing PEL bloat).
  - Delayed Retry ZSET: `webhook:retry:zset` indexed by Unix epoch retry timestamp (`score = epoch_now + backoff_delay`).
  - Dead-Letter Stream: `webhook:delivery:dlq` storing terminal failures (`3xx`, `4xx`, SSRF rejections, or `attempt > max_retries`).
- **Connection Pooling**:
  - `internal/transport/client_pool.py` manages async `httpx`/`httpcore` connection pools with short keepalive lifecycles (`keepalive_expiry <= 10s`) to prevent stale socket buildup across 2,500+ concurrent egress targets.
  - `internal/queue/redis_client.py` (`create_redis_client`) selects `redis.asyncio.cluster.RedisCluster` when `REDIS_CLUSTER_ADDRS` is configured (dedicated 6-node Bitnami Redis 7.2 Cluster in `egress-dmz`, see `deployments/redis.md`), or falls back to standalone `Redis.from_url(REDIS_URL)` for local development.
- **Payload & Response Limits**:
  - Hard 64 KB streaming ceiling (`internal/transport/response_guard.py`) on all downstream HTTP responses to prevent OOM and response bombs.
- **Resource Identification**:
  - High-entropy UUIDs/ULIDs for `delivery_id` and `trace_id`; explicit `tenant_id` partitioning.

### Layer 3: Architecture & Scale
- **Asynchronous Task Queues & Workers**:
  - Non-blocking `uvloop` event loop executing concurrent outbound HTTP/TLS dispatches (`>= 2,500` active connections per pod, `< 20 ms` event-loop lag).
- **Concurrency Control**:
  - Per-tenant local token buckets (`tenant_bucket.py`) eliminate distributed semaphore round-trips (ADR-004) while preventing head-of-line blocking across tenants.
  - Exponential backoff with full jitter (`internal/retry/backoff.py`: `[0, min(M, B * 2^attempt)]`) prevents thundering-herd retry storms.
- **High Availability & Redundancy**:
  - KEDA `ScaledObject` (`deployments/helm/templates/scaledobject.yaml`) scales pods automatically between `3` and `24` replicas based on `webhook:delivery:stream` pending queue depth.
- **Creational Design Patterns**:
  - Explicit dependency injection in `cmd/worker/main.py` and `cmd/delayed_poller/main.py` wiring configuration, Redis pools, `aiodns` resolver, pinned `httpcore.AsyncNetworkBackend` transport, signer, and telemetry emitters.

### Layer 4: Security & Identity
- **SSRF & Network Isolation**:
  - `internal/security/dns_resolver.py` + `ip_filter.py` + `internal/transport/pinned_transport.py`: Pre-flight `aiodns` lookup validates every A/AAAA record against RFC 1918, loopback, link-local (`169.254.0.0/16`), multicast, CGNAT (`100.64.0.0/10`), and IPv4-mapped IPv6 (`::ffff:...`), then dials the pinned IP directly with TLS SNI and `Host` header preserved.
  - `follow_redirects=False` blocks `3xx` redirect-based intranet scanning.
  - Host-level AWS IMDSv2 (`HttpTokens=required`, `HttpPutResponseHopLimit=1`) and Kubernetes `NetworkPolicy` (`deployments/helm/templates/networkpolicy.yaml`) block all pod-to-pod traffic and RFC 1918 egress at the network interface layer.
- **Cryptographic Payload Signing**:
  - `internal/security/signer.py` computes deterministic `HMAC-SHA256` signatures (`X-Signature-256`, `X-Timestamp`, `X-Delivery-ID`) within `P99 <= 0.5 ms`.
- **Configuration & Secrets Management**:
  - 12-factor environment configuration: non-sensitive production settings in `.env.prod` are synced to `deployments/helm/values.yaml` via `scripts/sync_env_to_deployments.py` (enforced by `.git/hooks/pre-commit`) and rendered dynamically into `deployments/helm/templates/configmap.yaml` with `checksum/config` pod-restart annotations on `Deployment` and `Rollout`.
  - Sensitive credentials (`REDIS_URL`, `REDIS_PASSWORD`, optional `SIGNING_SECRETS_JSON`) are injected into Kubernetes Secrets (`rag-webhook-redis-credentials`, `rag-webhook-signing-secrets`) by `.github/workflows/deploy.yml` (documented in `deployments/SECRET_MANAGEMENT.md`), never committed to source control.
- **Secured Logging**:
  - Structured JSON logs with strict redaction of HMAC secrets, `Authorization` headers, credentials, and PII/PHI.

### Layer 5: Observability & Quality
- **Structured Logging**: Machine-parseable JSON logs containing `trace_id`, `delivery_id`, `tenant_id`, `attempt`, `status_code`, and `duration_ms`.
- **Primary Prometheus Telemetry Metrics (`internal/telemetry/metrics.py`)**:
  - `webhook_delivery_attempts_total` (labels: `status` in `success | retry_scheduled | dlq_fatal`)
  - `webhook_response_bombs_intercepted_total` (counter tracking responses severed for exceeding 64 KB)
  - `webhook_ssrf_rejections_total` (counter tracking dropped requests violating IP policies)
  - `webhook_delayed_queue_depth` (gauge tracking items waiting in `webhook:retry:zset`)
  - `webhook_active_connections` (gauge tracking active in-flight sockets across worker pods)
- **Distributed Tracing (`internal/telemetry/tracer.py`)**: OpenTelemetry spans across queue ingestion, DNS resolution, pinned HTTP dispatch, and retry/DLQ routing.
- **Health Checks & Graceful Error Handling**: `/healthz` (liveness) and `/ready` (readiness probing Redis connectivity and drain state); sanitized error payloads.

---

## Folder Structure

Aligned with `tasks/RAG Webhook Delivery Worker Plan.pdf` Section 5 (plus `api/openapi/openapi.yaml` for continuous OpenAPI 3.1 contract sync):

```text
rag-webhook-delivery-worker/
├── cmd/
│   ├── worker/
│   │   └── main.py                     # Entry point: process bootstrap, uvloop lifecycle, probes
│   └── delayed_poller/
│       └── main.py                     # Light process moving due retries from ZSET to Stream
├── api/
│   ├── openapi/
│   │   └── openapi.yaml                # OpenAPI 3.1 specification (probes, metrics, schemas)
│   └── schema/
│       ├── delivery_task.py            # Pydantic schemas for webhook payloads and headers
│       └── delivery_result.py          # Schemas for DLQ records and audit receipts
├── internal/
│   ├── config/
│   │   └── settings.py                 # Timeouts, response byte limits (64KB), CIDR blocklists
│   ├── consumer/
│   │   ├── stream_consumer.py          # Redis Stream reader with immediate ACK on reschedule
│   │   └── tenant_bucket.py            # Local in-memory token-bucket concurrency bulkhead
│   ├── transport/
│   │   ├── pinned_transport.py         # Custom httpcore socket factory enforcing IP pinning
│   │   ├── client_pool.py              # Short keepalive connection pool configuration
│   │   └── response_guard.py           # Streaming response reader enforcing 64KB ceiling
│   ├── security/
│   │   ├── ip_filter.py                # Normalized IP validator (RFC 1918, IPv6-mapped IPv4)
│   │   ├── dns_resolver.py             # Asynchronous DNS lookup handling A and AAAA records
│   │   └── signer.py                   # HMAC-SHA256 signature generator
│   ├── retry/
│   │   ├── zset_scheduler.py           # Enqueues retry items into Redis ZSET with epoch timestamp
│   │   ├── backoff.py                  # Exponential backoff with full jitter formula
│   │   └── classifier.py               # Classifies status codes (4xx/3xx fatal vs. 5xx retryable)
│   ├── dlq/
│   │   └── publisher.py                # Publishes terminal failure records to DLQ stream
│   ├── queue/
│   │   └── redis_client.py             # Standalone Redis / RedisCluster async client factory
│   └── telemetry/
│       ├── metrics.py                  # Prometheus counters, response histograms, lag gauges
│       └── tracer.py                   # OpenTelemetry tracing spans
├── deployments/
│   ├── SECRET_MANAGEMENT.md            # Kubernetes Secret & GitHub Actions CD injection guide
│   ├── redis.md                        # Dedicated Bitnami Redis 7.2 Cluster guide & runbooks
│   ├── argocd/
│   │   ├── application.yaml            # ArgoCD Application for worker Helm chart (egress-dmz)
│   │   └── redis-cluster-application.yaml # ArgoCD Application for Bitnami Redis 7.2 Cluster
│   ├── docker/
│   │   ├── Dockerfile                  # Minimal multi-stage Python distroless container
│   │   └── docker-compose.redis.yml    # Local standalone Bitnami Redis 7.2 with AOF
│   └── helm/
│       ├── Chart.yaml
│       ├── values.yaml                 # Pod resource requests, KEDA scaling, synced .env.prod
│       ├── redis-cluster/
│       │   └── values.yaml             # 6-node Bitnami Redis 7.2 Cluster values
│       └── templates/
│           ├── configmap.yaml          # Dynamic ConfigMap from .Values.env
│           ├── deployment.yaml         # Worker & delayed-poller Deployments with checksum/config
│           ├── networkpolicy.yaml      # Egress DMZ network policy (blocks RFC 1918)
│           ├── rollout.yaml            # Argo Rollouts canary with checksum/config
│           ├── scaledobject.yaml       # KEDA ScaledObject driven by Redis Stream backlog
│           └── triggerauthentication.yaml # KEDA Redis Secret auth binding
├── scripts/
│   ├── sync_env_to_deployments.py      # Sync/drift check between .env.prod and Helm values.yaml
│   ├── deploy_redis_cluster.sh         # One-click Bash Redis Cluster Helm deploy & verify
│   └── deploy_redis_cluster.ps1        # One-click PowerShell Redis Cluster Helm deploy & verify
├── test/
│   ├── unit/                           # Signer tests, CIDR filter tests, backoff math
│   ├── security/                       # DNS rebinding, dual-stack spoofing, redirect trap tests
│   ├── chaos/                          # Slowloris hanging, response bomb, socket exhaustion tests
│   └── integration/                    # Testcontainers suites (Redis, Mock Webhook Endpoints)
├── .github/
│   └── workflows/
│       ├── ci.yml                      # Lint/typecheck, security/logging audit, OpenAPI sync, tests
│       └── deploy.yml                  # CD Secret injection & Helm deployment
├── pyproject.toml
├── Makefile
└── README.md
```
