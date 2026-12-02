#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${NAMESPACE:-egress-dmz}"
RELEASE_NAME="${RELEASE_NAME:-rag-webhook-delivery-worker-redis}"
VALUES_FILE="${VALUES_FILE:-deployments/helm/redis-cluster/values.yaml}"
SECRET_NAME="${SECRET_NAME:-rag-webhook-redis-credentials}"

for cmd in helm kubectl; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: Required tool '$cmd' is not installed or not in PATH." >&2
    exit 1
  fi
done

echo "Ensuring namespace '$NAMESPACE' exists..."
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

if ! kubectl get secret "$SECRET_NAME" -n "$NAMESPACE" >/dev/null 2>&1; then
  echo "WARNING: Secret '$SECRET_NAME' not found in namespace '$NAMESPACE'. Create it before pods start." >&2
fi

echo "Adding/updating Bitnami Helm repository..."
helm repo add bitnami https://charts.bitnami.com/bitnami --force-update
helm repo update bitnami

echo "Deploying $RELEASE_NAME to namespace $NAMESPACE..."
helm upgrade --install "$RELEASE_NAME" bitnami/redis-cluster \
  --namespace "$NAMESPACE" \
  --version "11.*" \
  -f "$VALUES_FILE"

echo "Waiting for Redis Cluster StatefulSet pods to become Ready..."
kubectl wait --for=condition=Ready pod \
  -l "app.kubernetes.io/instance=${RELEASE_NAME}" \
  -n "$NAMESPACE" \
  --timeout=300s

echo "Verifying Redis Cluster slot health..."
CLUSTER_INFO="$(kubectl exec -n "$NAMESPACE" "${RELEASE_NAME}-0" -- sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli cluster info')"
echo "$CLUSTER_INFO"

if ! echo "$CLUSTER_INFO" | grep -q "cluster_state:ok"; then
  echo "ERROR: Redis Cluster is not in 'cluster_state:ok'." >&2
  exit 1
fi

if ! echo "$CLUSTER_INFO" | grep -q "cluster_slots_assigned:16384"; then
  echo "ERROR: Expected 16384 assigned cluster slots." >&2
  exit 1
fi

echo "SUCCESS: Redis Cluster '$RELEASE_NAME' is healthy with all 16,384 slots assigned."
