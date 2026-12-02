# Dedicated Self-Hosted Bitnami Redis 7.2 Cluster (`rag-webhook-delivery-worker`)

This guide covers the dedicated **Bitnami Redis 7.2 Cluster** deployed alongside `rag-webhook-delivery-worker` in the `egress-dmz` namespace.

---

## 1. Topology & Latency Rationale

- **Topology**: 6-node cluster (`3` Primary shards + `3` Secondary replicas) managed via `bitnami/redis-cluster` (v11.x) with `cluster.init: true`, `5Gi` AOF/RDB persistence, and soft pod anti-affinity.
- **Sub-Millisecond Latency ($P99 < 1\text{ms}$)**: Placing a dedicated Redis Cluster in the same namespace (`egress-dmz`) and avoiding cross-namespace/external NAT hops keeps stream reads (`XREADGROUP`), acknowledgements (`XACK`), and delayed retry ZSET scheduling (`ZADD`/`ZRANGEBYSCORE`) on pod-to-pod cluster networking with sub-millisecond $P99$ RTT.
- **Authentication**: Uses the existing Kubernetes Secret `rag-webhook-redis-credentials` (`redis-password` key), preventing credential drift between the microservice, KEDA `TriggerAuthentication`, and Redis nodes.

> [!NOTE]
> Multi-key Redis operations (such as Lua scripts or pipelines across `STREAM_KEY` and `RETRY_ZSET_KEY`) in Redis Cluster require keys to map to the same hash slot via `{hash_tag}` (for example `{webhook}:delivery:stream` and `{webhook}:retry:zset`) if cross-key atomicity is needed across shards.

---

## 2. Internal Headless DNS Format

Each StatefulSet pod resolves directly via the headless Service:

```text
rag-webhook-delivery-worker-redis-<ordinal>.rag-webhook-delivery-worker-redis-headless.egress-dmz.svc.cluster.local:6379
```

The microservice uses `REDIS_CLUSTER_ADDRS` (synced from `.env.prod` into `deployments/helm/values.yaml`) to connect via `redis.asyncio.cluster.RedisCluster`:

```env
REDIS_CLUSTER_ADDRS=rag-webhook-delivery-worker-redis-0.rag-webhook-delivery-worker-redis-headless.egress-dmz.svc.cluster.local:6379,rag-webhook-delivery-worker-redis-1.rag-webhook-delivery-worker-redis-headless.egress-dmz.svc.cluster.local:6379,rag-webhook-delivery-worker-redis-2.rag-webhook-delivery-worker-redis-headless.egress-dmz.svc.cluster.local:6379
```

When `REDIS_CLUSTER_ADDRS` is unset (such as local development), the worker falls back to standalone `Redis.from_url(REDIS_URL)`.

---

## 3. Local Development, Kubernetes & ArgoCD Deployment

### Local Development (Docker Compose)

```bash
docker compose -f deployments/docker/docker-compose.redis.yml up -d
```

For local standalone Redis with password auth (`localdevpassword` by default):

```env
REDIS_URL=redis://:localdevpassword@localhost:6379/0
```

### One-Click Kubernetes Deployment (Helm)

Ensure the `rag-webhook-redis-credentials` Secret exists in `egress-dmz`, then run:

- **Linux / macOS**:
  ```bash
  bash scripts/deploy_redis_cluster.sh
  ```
- **Windows (PowerShell)**:
  ```powershell
  pwsh -File scripts/deploy_redis_cluster.ps1
  ```

### GitOps (ArgoCD)

Apply the declarative ArgoCD Application manifest:

```bash
kubectl apply -f deployments/argocd/redis-cluster-application.yaml
```

ArgoCD syncs `bitnami/redis-cluster` (`11.*`) with `deployments/helm/redis-cluster/values.yaml` into namespace `egress-dmz` with `prune: true`, `selfHeal: true`, and exponential retry backoff.

---

## 4. Day-2 Operational Runbooks

### Cluster Health & Slot Verification

```bash
kubectl exec -n egress-dmz rag-webhook-delivery-worker-redis-0 -- \
  sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli cluster info'
```

Verify `cluster_state:ok` and `cluster_slots_assigned:16384`. To inspect shard/replica topology:

```bash
kubectl exec -n egress-dmz rag-webhook-delivery-worker-redis-0 -- \
  sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli cluster nodes'
```

### Real-Time Latency Verification

```bash
kubectl exec -it -n egress-dmz rag-webhook-delivery-worker-redis-0 -- \
  sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli --latency -i 1'
```

### Prometheus Metrics

The Bitnami Redis exporter runs on port `9121` with pod annotations `prometheus.io/scrape: "true"` and `prometheus.io/port: "9121"`.
