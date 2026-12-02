# RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`)

Horizontally autoscaling Python 3.12+ (`uvloop`) egress DMZ microservice that consumes outbound webhook tasks from Redis Streams, enforces socket-level SSRF IP pinning via `aiodns` and `httpcore`, signs payloads with HMAC-SHA256, caps downstream responses at 64 KB, and schedules non-blocking delayed retries via Redis Sorted Sets (`webhook:retry:zset`).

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
