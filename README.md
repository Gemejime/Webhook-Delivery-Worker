# RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

Horizontally autoscaling Python 3.12+ (`uvloop`) egress DMZ microservice that consumes outbound webhook tasks from Redis Streams, enforces socket-level SSRF IP pinning via `aiodns` and `httpcore`, signs payloads with HMAC-SHA256, caps downstream responses at 64 KB, and schedules non-blocking delayed retries via Redis Sorted Sets (`webhook:retry:zset`).

## Local Development

```bash
# 1. Create local environment file (.env is for local development only)
cp .env.example .env

# 2. Start local standalone Bitnami Redis 7.2 with AOF persistence
docker compose -f deployments/docker/docker-compose.redis.yml up -d
```

For local runs with password-protected Docker Compose Redis, set `REDIS_URL=redis://:localdevpassword@localhost:6379/0` in `.env`.

## Environment Synchronization & Secret Management

- **Non-sensitive runtime config**: `.env.prod` (gitignored) is the single source of truth for `deployments/`. Sync changes into `deployments/helm/values.yaml` (rendered dynamically into `ConfigMap` with `checksum/config` pod-restart annotations):
  ```bash
  python scripts/sync_env_to_deployments.py --sync
  python scripts/sync_env_to_deployments.py --check-only
  ```
  A Git `pre-commit` hook enforces `--check-only` before every commit.
- **Sensitive credentials**: `REDIS_URL`, `REDIS_PASSWORD`, and optional `SIGNING_SECRETS_JSON` are never stored in `values.yaml` or `.env.prod`—they are injected into Kubernetes Secrets via `.github/workflows/deploy.yml` (see [deployments/SECRET_MANAGEMENT.md](deployments/SECRET_MANAGEMENT.md)).

## Dedicated Bitnami Redis 7.2 Cluster

Production deployments use a dedicated 6-node Bitnami Redis 7.2 Cluster (3 primaries + 3 replicas) in the `egress-dmz` namespace (see [deployments/redis.md](deployments/redis.md)):

```bash
# One-click Helm deployment (Bash or PowerShell)
bash scripts/deploy_redis_cluster.sh
pwsh -File scripts/deploy_redis_cluster.ps1

# Or GitOps via ArgoCD
kubectl apply -f deployments/argocd/redis-cluster-application.yaml
```

## Local Verification & Chaos Testing

```bash
# Lint, typecheck, SAST, and OpenAPI 3.1 validation
make lint
make typecheck
make security
make openapi-validate

# Unit & security tests
make test

# Chaos, Slowloris & soak tests (CI-safe defaults: 200 connections, 2.0s soak)
make test-chaos

# Full-scale chaos override (e.g., 2,500 slowloris connections, 48h soak)
CHAOS_SLOWLORIS_CONNECTIONS=2500 CHAOS_SOAK_SECONDS=172800 pytest test/chaos -v
```

## Container & Helm Deployment

```bash
# Build hardened non-root container image (UID 65532, zero shell utilities)
docker build -f deployments/docker/Dockerfile -t rag-webhook-delivery-worker:0.1.0 .

# Validate & render Helm chart (Deployment mode and Argo Rollouts canary mode)
helm lint deployments/helm
helm template rag-webhook deployments/helm --set rollout.enabled=false
helm template rag-webhook deployments/helm --set rollout.enabled=true
```
