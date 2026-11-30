# RAG Webhook Delivery Worker (`rag-webhook-delivery-worker`) - Project Overview

## Overview

The **`rag-webhook-delivery-worker`** is a horizontally autoscaling Python 3.12+ (`uvloop`) compute worker running in a dedicated egress DMZ. It consumes outbound webhook delivery tasks produced by the Go-based control plane (`rag-notification-dispatch-daemon`) via Redis Streams, enforces per-tenant local token-bucket bulkheads, generates deterministic HMAC-SHA256 payload signatures, executes strict socket-level SSRF defenses (pre-flight `aiodns` resolution + custom `httpcore` socket IP pinning), dispatches webhooks over non-blocking asynchronous HTTP/TLS transports with a hard 64 KB response guard, and routes retries via Redis Sorted Sets (`webhook:retry:zset`) or terminal failures to a Dead-Letter Queue (`webhook:delivery:dlq`) and `rag-telemetry-audit-daemon`.

```
OUTBOUND WEBHOOK DELIVERY PIPELINE
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                          rag-notification-dispatch-daemon                              │
│              (Evaluates notification rules & enqueues delivery tasks)                  │
└───────────────────────────────────────────┬────────────────────────────────────────────┘
                                            │ Redis Stream: webhook:delivery:stream
                                            ▼
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                              rag-webhook-delivery-worker                               │
│                                                                                        │
│ 1. Primary Stream Ingestion & Bulkhead Verification:                                   │
│    ├── Consume task from webhook:delivery:stream (Consumer Group)                      │
│    └── Local In-Memory Tenant Token Bucket (prevents per-tenant FD/capacity exhaustion)│
│                                                                                        │
│ 2. Pre-Flight DNS Resolution & Socket-Level SSRF Guard:                                │
│    ├── Async DNS lookup via aiodns (all A and AAAA records)                            │
│    ├── Reject RFC 1918, loopback, link-local (169.254.0.0/16), multicast, CGNAT, ::1   │
│    └── Reject IPv4-mapped IPv6 (::ffff:...) if any record violates public IP policy    │
│                                                                                        │
│ 3. Pinned Async Dispatch & Response Bomb Mitigation:                                   │
│    ├── HMAC-SHA256 signing (X-Signature-256, X-Timestamp, X-Delivery-ID, <=0.5ms P99)  │
│    ├── Custom httpcore socket factory dials pinned IP directly (TLS SNI + Host header) │
│    ├── follow_redirects=False (3xx treated as terminal SSRF/redirect trap -> DLQ)      │
│    └── Streaming response reader caps at 64 KB; severs TCP socket if exceeded          │
│                                                                                        │
│ 4. Outcome Classification, Immediate ACK & Routing:                                    │
│    ├── 2xx Success ──────────────────► XACK stream + emit delivery telemetry           │
│    ├── 408/429/5xx/Timeout (Retry) ──► ZADD webhook:retry:zset (epoch_now + jitter)    │
│    │                                   + immediate XACK (prevents PEL bloat)           │
│    └── 3xx/4xx/Max Retries (Fatal) ──► XADD webhook:delivery:dlq + XACK                │
└───────────────────────┬────────────────────────────────────────┬───────────────────────┘
                        │ Companion Delayed Poller               │ Terminal Audit Receipt
                        ▼                                        ▼
┌──────────────────────────────────────┐    ┌────────────────────────────────────────────┐
│           delayed_poller             │    │        rag-telemetry-audit-daemon          │
│  Lua ZRANGEBYSCORE + ZREM -> stream  │    │   (Consumes webhook:audit:stream receipts)   │
└──────────────────────────────────────┘    └────────────────────────────────────────────┘
```

---

## Strategic Objectives

1. **True Socket-Level SSRF Prevention**: Eliminate DNS rebinding Time-of-Check-to-Time-of-Use (TOCTOU) attacks via pre-flight `aiodns` resolution, strict CIDR validation across all A/AAAA records, and custom `httpcore` transport socket dialing that pins the validated IP directly while preserving TLS SNI and `Host` headers.
2. **Resilient Outbound Dispatch**: Provide at-least-once delivery with deterministic HMAC-SHA256 headers, zero event-loop blocking (`uvloop`), and non-blocking delayed retry queues (`webhook:retry:zset`) with immediate `XACK` on the primary stream.
3. **Bulkhead Isolation & Fair-Share Throttling**: Enforce per-tenant local concurrency limits via in-memory token buckets (`tenant_bucket.py`) so slow or malicious third-party endpoints cannot exhaust file descriptors or worker capacity.
4. **OOM & Stream Bomb Immunity**: Read downstream response bodies via bounded streaming buffers (`response_guard.py`), enforcing a hard 64 KB cap and immediately severing TCP sockets if violated or hung.
5. **Continuous Documentation & Contract Synchronization**: Ensure OpenAPI 3.1 specifications (`api/openapi/openapi.yaml`) and [`.ai/doc-api.md`](doc-api.md) are continuously synchronized with every code change or addition, no matter how small.

---

## Calibrated Quantitative SLOs & SLIs

- **Delivery Ingress-to-Dispatch Latency**: **P95 $\le 150\text{ ms}$** for non-throttled targets from queue ingestion to initial HTTP POST.
- **Concurrent Egress Connections**: Sustain **$\ge 2,500$ outbound HTTP/TLS requests per pod** without socket leaks or event-loop starvation (**$< 20\text{ ms}$ event-loop lag**).
- **Cryptographic Overhead**: **P99 $\le 0.5\text{ ms}$** per envelope for HMAC-SHA256 signing.
- **Memory & Pod Footprints**:
  - Stable container memory profile without custom native heap allocators.
  - CPU Request / Limit: `500m` / `2000m`
  - Memory Request / Limit: `512 MiB` / `1.5 GiB`
  - Autoscaling: KEDA `ScaledObject` driven by Redis Stream pending backlog (`3` to `24` replicas).

---

## Scope & Exclusions

### In-Scope
- **Ingestion from Primary Queue**: Consuming dispatch tasks from Redis Streams (`webhook:delivery:stream`).
- **Pre-Flight DNS Resolution & Socket-Level IP Pinning**: Resolving hostnames via `aiodns`, validating all IPs against RFC 1918, loopback, link-local, multicast, CGNAT, and IPv4-mapped IPv6 ranges, and binding sockets directly to the resolved IP while preserving TLS SNI and `Host` headers.
- **Delayed Retry Scheduling**: Moving failed retryable deliveries (`408`, `429`, `5xx`, network timeouts) out of the primary stream into a Redis Sorted Set (`webhook:retry:zset`) indexed by Unix epoch retry timestamp (`score = epoch_now + backoff_delay`) to prevent Consumer Group Pending Entries List (PEL) starvation, paired with a companion `delayed_poller` Deployment (atomic Lua `ZRANGEBYSCORE` + `ZREM`).
- **Response Bomb Mitigation**: Reading downstream response bodies via bounded streaming buffers, enforcing a hard 64 KB cap and immediately severing sockets if violated.
- **Dead-Letter Queue (DLQ) & Audit Logging**: Routing non-retryable responses (terminal `4xx` codes, `3xx` redirects, SSRF rejections, or exhausted retries at `max_retries = 5`) to `webhook:delivery:dlq` and publishing terminal audit receipts to `webhook:audit:stream` (consumed by `rag-telemetry-audit-daemon`).

### Exclusions (Explicitly Out-of-Scope)
- **Notification Rule Evaluation**: Matching pipeline milestones or filtering tenant notification preferences (owned by `rag-notification-dispatch-daemon`).
- **Tenant Webhook URL/Secret Management**: Administrative CRUD for tenant URLs and secret storage (owned by `rag-kb-catalog-service`).
- **Distributed Multi-Service Semaphores**: No per-request distributed locking; concurrency is handled locally per worker with tenant-partitioned streams and local token buckets.
- **SSE/WebSocket Streaming**: Client browser real-time event streaming (handled by `rag-notification-dispatch-daemon`).
