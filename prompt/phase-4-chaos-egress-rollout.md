# Phase 4 Implementation Plan: Chaos Hardening & Egress DMZ Rollout

## 1. Goal
Implement **Phase 4: Chaos Hardening & Egress DMZ Rollout** for `rag-webhook-delivery-worker` as specified in [`.ai/progress-tracker.md`](../.ai/progress-tracker.md), [`.ai/architecture.md`](../.ai/architecture.md), [`.ai/security.md`](../.ai/security.md), [`.ai/code-standards.md`](../.ai/code-standards.md), and `tasks/RAG Webhook Delivery Worker Plan.pdf`.

## 2. Deliverables & Files

1. **Chaos, Slowloris & Soak Test Suite (`test/chaos/`)**:
   - `test/chaos/__init__.py`
   - `test/chaos/test_response_bomb_chaos.py`:
     - Spins up a local raw `asyncio` TCP/HTTP server on `127.0.0.1` streaming an infinite chunked HTTP response and a simulated >1 GB compressed gzip stream.
     - Uses a test-only `SafeDNSResolver` returning a public IP (e.g., `93.184.216.34`) paired with a thin `httpcore.AsyncNetworkBackend` test adapter that redirects the pinned `(93.184.216.34, port)` TCP dial to `("127.0.0.1", local_port)` over real OS sockets—exercising full `PinnedHTTPTransport` IP pinning + `WebhookClientPool` + `response_guard.py` without weakening `ip_filter.py`.
     - Verifies both `response_guard.py` rejection paths over real TCP sockets: immediate pre-body abort on `Content-Length > 65536` (`bytes_read == 0`) and forced TCP socket severing on streaming/chunked >64 KB gzip payloads as soon as `bytes_read > 65536`, keeping process heap/memory flat (using stdlib `tracemalloc`, plus optional `sys.platform != "win32"` `resource` checks; do not require `psutil`).
   - `test/chaos/test_slowloris_and_soak.py`:
     - **Slowloris Connection Starvation**: Concurrently opens high-volume connections (configurable up to 2,500 via `CHAOS_SLOWLORIS_CONNECTIONS`, defaulting to a CI-safe value such as `200` when unset and supporting `2500` in full chaos runs with a POSIX `RLIMIT_NOFILE` guard) to local `asyncio` endpoints dripping response bytes slowly via the same pinned-to-local test backend adapter; verifies `HTTP_READ_TIMEOUT_SECONDS` / `HTTP_CONNECT_TIMEOUT_SECONDS` trigger deterministically, sockets close cleanly without descriptor leaks, and `uvloop`/asyncio event-loop lag stays `< 20 ms`.
     - **Steady-State Leak/Soak Test**: Runs continuous concurrent dispatches through `WebhookDeliveryHandler.handle()` (with in-memory/fake Redis retry scheduler & DLQ so `WEBHOOK_ACTIVE_CONNECTIONS` is genuinely exercised; configurable duration via `CHAOS_SOAK_SECONDS`, defaulting to a fast CI-safe burst soak of `2.0s`, and supporting `172800s` for 48-hour soak runs) and asserts bounded heap growth (`tracemalloc`) and zero active connection gauge leaks (`webhook_active_connections == 0` after drain).
   - Also add `test/unit/test_deployment_manifests.py` to parse `deployments/helm/Chart.yaml`, `deployments/helm/values.yaml`, `deployments/helm/argocd/application.yaml`, and rendered templates with `PyYAML` and validate Helm template & Dockerfile invariants structurally (plus `helm template` when `helm` is installed via `shutil.which("helm")`, for both `rollout.enabled=false` and `rollout.enabled=true`): `HttpTokens=required` and `HttpPutResponseHopLimit=1` documented/annotated, `runAsNonRoot`, `readOnlyRootFilesystem`, `drop: ["ALL"]`, RFC 1918 + `169.254.0.0/16` + `100.64.0.0/10` egress block (and `delayed-poller` isolated from public NAT egress), KEDA `3..24` at lag `100`, ArgoCD `RespectIgnoreDifferences=true` + `ignoreDifferences` on `/spec/replicas` for both `Deployment` and `Rollout`, and no inline Redis credentials.

2. **Containerization (`deployments/docker/Dockerfile`)**:
   - Multi-stage build using `python:3.12-slim` builder stage (installing dependencies into `/opt/venv` with `pip install --no-cache-dir .`) and a matching Python 3.12 non-root runtime stage (UID `65532`): prefer a hardened `python:3.12-slim` non-root stage (`USER 65532`, shells/apt stripped) so native C/Rust extensions (`uvloop`, `aiodns`/`pycares`, `pydantic-core`) have all required shared libraries, or `gcr.io/distroless/base-debian12:nonroot` / `cc-debian12:nonroot` copying `/usr/local` Python 3.12 + `/opt/venv` + required shared libs (verified via `docker run` import smoke check; avoid `distroless/python3-debian12`'s Python 3.11 ABI mismatch with `requires-python = ">=3.12"`).
   - Zero shell utilities in runtime image, `PYTHONUNBUFFERED=1`, `PYTHONDONTWRITEBYTECODE=1`, `PYTHONPATH=/app`, `PATH="/opt/venv/bin:$PATH"`.
   - Exposes port `8080` for `/healthz`, `/ready`, `/metrics`, `/openapi.yaml`, `/docs`.
   - Default `ENTRYPOINT ["/opt/venv/bin/python", "-m", "cmd.worker.main"]` (overridable to `cmd.delayed_poller.main` in Helm for the poller Deployment).

3. **Helm Chart, Egress DMZ Manifests & ArgoCD Progressive Rollout (`deployments/helm/`)**:
   - `deployments/helm/Chart.yaml`: Chart metadata (`name: rag-webhook-delivery-worker`, `apiVersion: v2`, `version: 0.1.0`, `appVersion: "0.1.0"`).
   - `deployments/helm/values.yaml`: Calibrated defaults:
     - Worker resources: `requests: {cpu: 500m, memory: 512Mi}`, `limits: {cpu: 2000m, memory: 1.5Gi}`
     - KEDA: `minReplicaCount: 3`, `maxReplicaCount: 24`, `pendingEntriesCount: "100"`, `stream: webhook:delivery:stream`, `consumerGroup: rag-webhook-delivery-workers`, and `TriggerAuthentication` / secret-ref support for Redis auth (never inline credentials).
     - ArgoCD progressive rollout toggle (`rollout.enabled: false` by default) with canary steps (`setWeight`, `pause`) and Prometheus analysis gates.
     - Egress DMZ node pool `nodeSelector` / `tolerations` placeholders, AWS IMDSv2 host requirement (`HttpTokens=required`, `HttpPutResponseHopLimit=1`)
     - Security context: `runAsNonRoot: true`, `runAsUser: 65532`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities: {drop: ["ALL"]}`
     - NetworkPolicy targets & CIDRs: parameterized `podSelector`/`namespaceSelector`/CIDRs for DNS (`kube-system` `:53`), Redis (`:6379`), and `rag-telemetry-audit-daemon` (since cluster services typically live in `10.0.0.0/8` or `172.16.0.0/12`), plus public NAT egress (`0.0.0.0/0` except `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `169.254.0.0/16`, and CGNAT `100.64.0.0/10`).
     - `delayedPoller` configuration (`replicaCount: 1`, `cmd.delayed_poller.main`).
   - `deployments/helm/templates/deployment.yaml`:
     - Worker `Deployment` (`cmd.worker.main`, active when `rollout.enabled=false`) with hardened `securityContext`, `/healthz` and `/ready` HTTP probes on `:8080`, Prometheus scrape annotations, `terminationGracePeriodSeconds: 30`, and `tmpfs` `/tmp` mount for `readOnlyRootFilesystem: true`.
     - `delayed-poller` `Deployment` (`cmd.delayed_poller.main`, always active) with the same hardened `securityContext`, `terminationGracePeriodSeconds: 30`, and `tmpfs` `/tmp` mount—**without** `:8080` HTTP probes (since `cmd/delayed_poller/main.py` does not bind an HTTP server).
   - `deployments/helm/templates/service.yaml`:
     - ClusterIP `Service` exposing `:8080` for worker pods (Prometheus scraping and Argo Rollouts canary/stable service references); does not select `delayed-poller`.
   - `deployments/helm/templates/rollout.yaml`, `deployments/helm/templates/analysistemplate.yaml` & `deployments/helm/argocd/application.yaml`:
     - Argo Rollouts `Rollout` template (active when `rollout.enabled=true`) alongside `deployment.yaml` for canary progressive delivery (`setWeight` + `pause` + `AnalysisTemplate` in `templates/analysistemplate.yaml` querying `sum(rate(webhook_delivery_attempts_total{status="dlq_fatal",...}[2m]))` and `sum(rate(webhook_delivery_attempts_total{status="retry_scheduled",...}[2m]))`, noting that pod/revision labels rely on Prometheus K8s service-discovery relabeling since the app metric only emits `status`).
     - ArgoCD `Application` manifest (`deployments/helm/argocd/application.yaml`) for GitOps sync pointing to `deployments/helm`, explicitly enabling `rollout.enabled=true` via Helm parameters/values, setting `syncOptions: ["RespectIgnoreDifferences=true"]`, and configuring `ignoreDifferences` on `/spec/replicas` for **both** `apps/Deployment` and `argoproj.io/Rollout` so ArgoCD does not fight KEDA autoscaling (`3..24` replicas).
   - `deployments/helm/templates/networkpolicy.yaml`:
     - Component-scoped `NetworkPolicy` with `policyTypes: [Ingress, Egress]`:
       - **Worker pods**: Ingress denies all except `:8080` from Prometheus / kubelet probes; Egress denies pod-to-pod traffic, blocks IPv4 RFC 1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), link-local/IMDS (`169.254.0.0/16`), and CGNAT (`100.64.0.0/10`) (plus IPv6 `fc00::/7`, `fe80::/10`, `::1/128` when dual-stack), and allows DNS (`:53`), Redis (`:6379`), `rag-telemetry-audit-daemon`, and public internet via NAT Gateway.
       - **`delayed-poller` pods**: Ingress `Deny All`; Egress restricted solely to DNS (`:53`) and Redis (`:6379`)—no public internet NAT egress.
   - `deployments/helm/templates/scaledobject.yaml` & `deployments/helm/templates/triggerauthentication.yaml`:
     - KEDA `ScaledObject` dynamically targeting `apps/v1 Deployment` (`rollout.enabled=false`) or `argoproj.io/v1alpha1 Rollout` (`rollout.enabled=true`) with `redis-streams` trigger on `webhook:delivery:stream` / `rag-webhook-delivery-workers` (`pendingEntriesCount: "100"`), `minReplicaCount: 3`, `maxReplicaCount: 24`, referencing `TriggerAuthentication` (`templates/triggerauthentication.yaml` / secret ref) for Redis auth.

4. **CI, Tooling, Documentation & Verification**:
   - Update `Makefile` (add `test-chaos` / include `test/chaos` with CI-safe defaults) and `.github/workflows/ci.yml` (`test-suites` job for `test/chaos`, plus a `helm-lint` step using `azure/setup-helm@v4` for `helm lint` and `helm template` with `rollout.enabled=false` and `rollout.enabled=true`).
   - Update `.ai/progress-tracker.md` marking Phase 4 as `Completed`.
   - Update `README.md` if needed with Docker/Helm/Chaos test instructions.
   - Verify `.ai/doc-api.md` and `api/openapi/openapi.yaml` remain in sync (and pass `openapi-spec-validator`).

## 3. Security & Verification Gates
- `ruff format --check .` and `ruff check .`
- `mypy --strict cmd internal api`
- `bandit -r cmd internal api -ll`
- Secured-logging & SSRF invariant audit
- `openapi-spec-validator` on `api/openapi/openapi.yaml`
- `pytest test/unit test/security test/chaos -v`
- `helm lint deployments/helm` and `helm template deployments/helm` (both `rollout.enabled=false` and `rollout.enabled=true`)
- `docker build` + `docker run --rm ... python -c "import uvloop, aiodns, pydantic, fastapi, redis"` smoke check (if Docker is available)
- At least 2 conventional git commits during Phase 4.
