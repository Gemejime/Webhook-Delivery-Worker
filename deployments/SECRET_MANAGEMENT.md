# Secret Management Guide (`rag-webhook-delivery-worker`)

This document describes how non-sensitive configuration and sensitive credentials are separated, injected, and rotated for **`rag-webhook-delivery-worker`** in Kubernetes.

---

## 1. Separation of Configuration vs. Secrets

| Concern | Source of Truth | Sync / Injection Mechanism | Kubernetes Resource |
| :--- | :--- | :--- | :--- |
| **Non-sensitive runtime config** (`LOG_LEVEL`, `STREAM_READ_COUNT`, timeouts, backoff) | `.env.prod` (gitignored) | `python scripts/sync_env_to_deployments.py --sync` -> `deployments/helm/values.yaml` | `ConfigMap` (`<release>-config`) |
| **Sensitive credentials** (`REDIS_URL` with auth, `REDIS_PASSWORD`, HMAC signing keys) | GitHub Actions Environment Secrets (or external secret manager) | `.github/workflows/deploy.yml` -> `kubectl apply` | `Secret` (`rag-webhook-redis-credentials`, optional `rag-webhook-signing-secrets`) |
| **Local development** | `.env` (copied from `.env.example`, gitignored) | Loaded locally only; **never** synced to `deployments/` | N/A |

> [!IMPORTANT]
> `scripts/sync_env_to_deployments.py` automatically strips any key containing `PASSWORD`, `SECRET`, `TOKEN`, or `KEY` when syncing `.env.prod` to `deployments/helm/values.yaml`. Credentials must never be committed to Git or placed in `values.yaml`.

---

## 2. Kubernetes Secrets Contract

The Helm chart in `deployments/helm/` expects the following Kubernetes `Secret` objects in the target namespace:

### A. Redis Credentials (`redis.auth.existingSecret` — Required)

- **Default Secret name**: `rag-webhook-redis-credentials`
- **Keys**:
  - `redis-url` (`redis.auth.urlSecretKey`): Full Redis connection string (e.g., `rediss://:<password>@redis.redis.svc.cluster.local:6379/0`), injected as `REDIS_URL` into both `worker` and `delayed-poller` containers.
  - `redis-password` (`redis.auth.passwordSecretKey`): Redis password used by KEDA `TriggerAuthentication` (`deployments/helm/templates/triggerauthentication.yaml`) to autoscale on Redis Stream lag.

### B. HMAC Signing Secrets (`signingSecrets.existingSecret` — Optional)

- **Secret name** (when enabled): `rag-webhook-signing-secrets`
- **Key**: `secrets.json` (or individual secret files)
- Mounted read-only at `/etc/webhook-signing-secrets` with `SIGNING_SECRETS_PATH=/etc/webhook-signing-secrets` when `signingSecrets.existingSecret` is non-empty.

---

## 3. CI/CD Secret Injection (GitHub Actions)

Deployments are automated via [`.github/workflows/deploy.yml`](../.github/workflows/deploy.yml) using GitHub Actions **Environments** (`staging`, `production`).

### Required GitHub Environment Secrets

Configure the following secrets in **GitHub Repository Settings -> Environments -> `<environment>`**:

| GitHub Secret | Required | Purpose |
| :--- | :--- | :--- |
| `KUBE_CONFIG` | Yes | Base64-encoded kubeconfig for the target cluster. |
| `REDIS_URL` | Yes | Production/staging Redis URI with credentials (`rediss://...`). |
| `REDIS_PASSWORD` | Yes | Redis password for KEDA `TriggerAuthentication`. |
| `SIGNING_SECRETS_JSON` | No | Optional JSON payload of preloaded HMAC signing secrets mounted at `/etc/webhook-signing-secrets/secrets.json`. |

### How Injection Works

1. The workflow decodes `KUBE_CONFIG` to `$HOME/.kube/config` with `0600` permissions (and removes it in an `if: always()` cleanup step).
2. It upserts `rag-webhook-redis-credentials` idempotently without writing plaintext manifests to disk:
   ```bash
   kubectl create secret generic rag-webhook-redis-credentials \
     --namespace rag-webhook-delivery \
     --from-literal=redis-url="$REDIS_URL" \
     --from-literal=redis-password="$REDIS_PASSWORD" \
     --dry-run=client -o yaml | kubectl apply -f -
   ```
3. If `SIGNING_SECRETS_JSON` is set, it upserts `rag-webhook-signing-secrets` and passes `--set signingSecrets.existingSecret=rag-webhook-signing-secrets` to Helm.
4. It runs `helm upgrade --install` with `--atomic`.

---

## 4. Manual Provisioning (Bootstrap / Staging)

To create the required Secrets manually in a cluster without running the CD workflow:

```bash
kubectl create namespace rag-webhook-delivery --dry-run=client -o yaml | kubectl apply -f -

kubectl create secret generic rag-webhook-redis-credentials \
  --namespace rag-webhook-delivery \
  --from-literal=redis-url='rediss://:REPLACE_WITH_PASSWORD@redis.redis.svc.cluster.local:6379/0' \
  --from-literal=redis-password='REPLACE_WITH_PASSWORD' \
  --dry-run=client -o yaml | kubectl apply -f -
```

Optional signing secrets:

```bash
kubectl create secret generic rag-webhook-signing-secrets \
  --namespace rag-webhook-delivery \
  --from-file=secrets.json=/path/to/secrets.json \
  --dry-run=client -o yaml | kubectl apply -f -
```

---

## 5. Secret Rotation & Security Invariants

- **Rotating Redis Credentials (`REDIS_URL` & `REDIS_PASSWORD`)**:
  1. **Add new credential on Redis (dual-valid window)**: Update Redis ACLs / auth configuration so Redis accepts **both** the old and new credentials simultaneously. Keep the old credential valid until all worker pods, `delayed-poller` pods, and KEDA have switched.
  2. **Update GitHub Environment Secrets & Deploy**: Update `REDIS_URL` and `REDIS_PASSWORD` in GitHub Environment Secrets and re-run `CD - Deploy rag-webhook-delivery-worker` (or apply a new versioned `Secret` via `kubectl` and pass `redis.auth.existingSecret=<versioned-name>` to Helm, retaining the previous `Secret` for rollback).
  3. **Restart Workloads**: Trigger a rolling restart so pods pick up the updated `REDIS_URL` and `REDIS_PASSWORD` environment variables:
     - When `rollout.enabled=false` (standard `Deployment`):
       ```bash
       kubectl rollout restart deployment/rag-webhook-delivery-worker -n rag-webhook-delivery
       ```
     - When `rollout.enabled=true` (Argo `Rollout`):
       ```bash
       kubectl argo rollouts restart rag-webhook-delivery-worker -n rag-webhook-delivery
       ```
     - Delayed Poller (`Deployment`):
       ```bash
       kubectl rollout restart deployment/rag-webhook-delivery-worker-delayed-poller -n rag-webhook-delivery
       ```
  4. **Validate Authentication Before Finalizing**: Verify `/ready` returns `200`, check worker and `delayed-poller` structured JSON logs for Redis connection errors, and confirm KEDA `ScaledObject` (`kubectl get scaledobject -n rag-webhook-delivery`) is polling without auth failures. Only after validation succeeds, revoke the old credential on Redis.
  5. **Rollback Sequence (if validation fails)**:
     - Roll back the Helm release (`helm rollback rag-webhook-delivery-worker -n rag-webhook-delivery`) so pods and KEDA revert to the retained previous `Secret`, or restore the prior `REDIS_URL` / `REDIS_PASSWORD` in GitHub Environment Secrets and re-run `CD - Deploy rag-webhook-delivery-worker`.
     - Restart the worker (`Deployment` or `Rollout`) and `delayed-poller` using the commands above, and confirm `/ready` returns `200` before investigating.
- **Rotating Signing Secrets**:
  1. Update `SIGNING_SECRETS_JSON` in GitHub Environment Secrets and re-run `CD - Deploy rag-webhook-delivery-worker` (or apply the updated `Secret` via `kubectl`).
  2. Restart the worker (`Deployment` or `Rollout`) and `delayed-poller` as shown above so in-memory `FileSecretResolver` caches reload immediately. *(Mounted volume secrets also update after kubelet sync, though restarting pods ensures immediate reload of in-memory caches.)*
- **ConfigMap Changes**: Updating non-sensitive values via `.env.prod` + `--sync` automatically changes the `checksum/config` pod template annotation in `deployment.yaml` and `rollout.yaml`, triggering a rolling restart on the next Helm upgrade.
- **Secured Logging**: Never log `REDIS_URL` credentials, `signing_secret` values, or `Authorization` headers. Application logs must remain structured JSON with correlation IDs only.
