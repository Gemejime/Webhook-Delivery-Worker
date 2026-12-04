# Architecture — RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

`rag-webhook-delivery-worker` is a horizontally autoscaling Python 3.12+ (`uvloop`) egress DMZ microservice that consumes outbound webhook tasks from Redis Streams, enforces socket-level SSRF IP pinning, signs payloads with HMAC-SHA256, caps downstream responses at 64 KB, and schedules non-blocking delayed retries via Redis Sorted Sets.

---

## High-Level System Architecture

```mermaid
flowchart LR
    Prod[".env.prod (Single Source of Truth)"] -->|"sync_env_to_deployments.py --sync"| Values["deployments/helm/values.yaml"]
    Values --> CM["ConfigMap (configmap.yaml)"]
    GH["GitHub Actions CD (.github/workflows/deploy.yml)"] -->|"kubectl apply"| Sec["K8s Secrets (rag-webhook-redis-credentials)"]

    CM --> Worker["Worker Pods (cmd/worker/main.py)"]
    Sec --> Worker
    Sec --> Poller["Delayed Poller (cmd/delayed_poller/main.py)"]
    Sec --> KEDA["KEDA ScaledObject (3..24 replicas)"]

    Redis["Bitnami Redis 7.2 Cluster (6 nodes, egress-dmz)"] <-->|"XREADGROUP / XACK"| Worker
    Redis <-->|"ZRANGEBYSCORE / XADD"| Poller
    Redis -.->|"Stream Lag"| KEDA

    Worker -->|"aiodns + CIDR filter + Pinned IP"| Target["External Webhook Target (HTTPS, no redirects)"]
    Worker -->|"Terminal failure"| DLQ["webhook:delivery:dlq & webhook:audit:stream"]
```

---

## Core Components

### 1. Entrypoints (`cmd/`)
- **`cmd/worker/main.py`**: Bootstraps `Settings` (`internal/config/settings.py`), configures `uvloop`, structured JSON logging, OpenTelemetry tracing, and Prometheus metrics, serves FastAPI operational endpoints (`/healthz`, `/ready`, `/metrics`, `/openapi.yaml`, `/docs`) on port `8080`, and runs the Redis Stream consumer loop with graceful `SIGINT`/`SIGTERM` draining.
- **`cmd/delayed_poller/main.py`**: Companion Deployment polling `webhook:retry:zset` via an atomic Lua script (`ZRANGEBYSCORE` + `ZREM`) and re-enqueuing due retries into `webhook:delivery:stream`.

### 2. Redis 7.2 Broker & State (`internal/queue/`, `deployments/helm/redis-cluster/`)
- **Client Factory (`internal/queue/redis_client.py`)**: Instantiates `redis.asyncio.cluster.RedisCluster` when `REDIS_CLUSTER_ADDRS` is configured (production in-cluster Bitnami Redis 7.2 Cluster), or falls back to standalone `Redis.from_url(REDIS_URL)` for local development (`deployments/docker/docker-compose.redis.yml`).
- **Topology**: 6-node Bitnami Redis 7.2 Cluster (3 primary shards + 3 replicas) in namespace `egress-dmz` with `5Gi` AOF/RDB persistence and Prometheus metrics on port `9121` (managed via `deployments/argocd/redis-cluster-application.yaml` or `scripts/deploy_redis_cluster.{sh,ps1}`).
- **Data Structures**:
  - `webhook:delivery:stream`: Primary Consumer Group stream (`XACK`ed immediately on `2xx`, retry reschedule, or DLQ).
  - `webhook:retry:zset`: Delayed retry Sorted Set scored by Unix epoch retry timestamp.
  - `webhook:delivery:dlq` & `webhook:audit:stream`: Terminal failure records and compliance audit receipts.

### 3. SSRF Defense, Transport & Signing (`internal/security/`, `internal/transport/`, `internal/consumer/`)
- **Socket-Level IP Pinning**: `SafeDNSResolver` (`aiodns`) resolves all A/AAAA records once, `ip_filter.py` rejects RFC 1918, loopback, link-local (`169.254.0.0/16`), multicast, CGNAT (`100.64.0.0/10`), and IPv4-mapped IPv6 addresses, and `pinned_transport.py` (`httpcore.AsyncNetworkBackend`) dials the validated IP directly with TLS SNI and `Host` preserved.
- **Redirect & Response Bomb Guards**: `follow_redirects=False` routes `3xx` responses to `webhook:delivery:dlq`; `response_guard.py` enforces a hard 64 KB (`65,536` bytes) streaming cap with immediate socket termination.
- **Per-Tenant Bulkhead & Signing**: `tenant_bucket.py` enforces local token-bucket rate/concurrency limits; `signer.py` adds `X-Signature-256` (HMAC-SHA256), `X-Timestamp`, and `X-Delivery-ID` headers.
- **Retry Backoff**: `backoff.py` computes exponential backoff with full jitter (`[0, min(M, B * 2^attempt)]`) for retryable failures (`408`, `429`, `5xx`, timeouts).

### 4. Deployment, Configuration & Secret Management (`deployments/`, `scripts/`, `.github/workflows/`)
- **ConfigMap Sync**: `.env.prod` is synced into `deployments/helm/values.yaml` via `scripts/sync_env_to_deployments.py --sync` (excluding `PASSWORD`/`SECRET`/`TOKEN`/`KEY` keys) and enforced by `.git/hooks/pre-commit` (`--check-only`). `deployments/helm/templates/configmap.yaml` renders `.Values.env` dynamically, and `checksum/config` annotations in `deployment.yaml` and `rollout.yaml` trigger rolling restarts on config changes.
- **Secret Injection**: `.github/workflows/deploy.yml` injects `REDIS_URL`, `REDIS_PASSWORD`, and optional `SIGNING_SECRETS_JSON` from GitHub Environment Secrets into Kubernetes Secrets (`rag-webhook-redis-credentials`, `rag-webhook-signing-secrets`). See `deployments/SECRET_MANAGEMENT.md`.
- **Network & Node Hardening**: `deployments/helm/templates/networkpolicy.yaml` restricts egress to DNS, in-cluster Redis (`egress-dmz`), telemetry, and public internet (blocking private CIDRs); `values.yaml` enforces non-root UID `65532`, read-only rootfs, and AWS IMDSv2 hop limit `1`.

---

## Repository Layout

```text
rag-webhook-delivery-worker/
├── api/
│   ├── openapi/openapi.yaml                  # OpenAPI 3.1 contract
│   └── schema/                               # Pydantic v2 schemas (delivery_task, delivery_result)
├── cmd/
│   ├── worker/main.py                        # Worker entrypoint, FastAPI probes, stream consumer
│   └── delayed_poller/main.py                # Delayed retry ZSET -> Stream poller
├── internal/
│   ├── config/settings.py                    # 12-factor pydantic-settings configuration
│   ├── consumer/                             # Stream consumer & per-tenant token bucket
│   ├── dlq/                                  # DLQ & audit stream publisher
│   ├── queue/redis_client.py                 # Standalone Redis / RedisCluster client factory
│   ├── retry/                                # ZSET scheduler, exponential backoff, classifier
│   ├── security/                             # aiodns resolver, CIDR IP filter, HMAC signer
│   ├── telemetry/                            # Structured JSON logging, Prometheus, OpenTelemetry
│   └── transport/                            # Pinned httpcore transport, pool, 64 KB guard
├── deployments/
│   ├── SECRET_MANAGEMENT.md                  # K8s Secret & GitHub Actions CD injection guide
│   ├── redis.md                              # Dedicated Bitnami Redis 7.2 Cluster guide
│   ├── argocd/                               # ArgoCD Applications (worker & redis-cluster)
│   ├── docker/                               # Distroless Dockerfile & local Redis Compose
│   └── helm/                                 # Helm chart, templates/, and redis-cluster/values.yaml
├── scripts/
│   ├── sync_env_to_deployments.py            # .env.prod <-> values.yaml sync & drift check
│   ├── deploy_redis_cluster.sh               # Bash Redis Cluster deploy & slot verification
│   └── deploy_redis_cluster.ps1              # PowerShell Redis Cluster deploy & slot verification
├── test/                                     # unit/, security/, integration/, chaos/
├── .github/workflows/                        # ci.yml & deploy.yml
├── README.md
└── architecture.md
```
