[CmdletBinding()]
param(
    [string]$Namespace = $(if ($env:NAMESPACE) { $env:NAMESPACE } else { "egress-dmz" }),
    [string]$ReleaseName = $(if ($env:RELEASE_NAME) { $env:RELEASE_NAME } else { "rag-webhook-delivery-worker-redis" }),
    [string]$ValuesFile = $(if ($env:VALUES_FILE) { $env:VALUES_FILE } else { "deployments/helm/redis-cluster/values.yaml" }),
    [string]$SecretName = $(if ($env:SECRET_NAME) { $env:SECRET_NAME } else { "rag-webhook-redis-credentials" })
)

$ErrorActionPreference = "Stop"

foreach ($tool in @("helm", "kubectl")) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        Write-Error "Required tool '$tool' is not installed or not in PATH."
        exit 1
    }
}

Write-Host "Ensuring namespace '$Namespace' exists..."
kubectl create namespace $Namespace --dry-run=client -o yaml | kubectl apply -f -

$secretExists = $true
try {
    kubectl get secret $SecretName -n $Namespace *> $null
} catch {
    $secretExists = $false
}
if (-not $secretExists) {
    Write-Warning "Secret '$SecretName' not found in namespace '$Namespace'. Create it before pods start."
}

Write-Host "Adding/updating Bitnami Helm repository..."
helm repo add bitnami https://charts.bitnami.com/bitnami --force-update
helm repo update bitnami

Write-Host "Deploying $ReleaseName to namespace $Namespace..."
helm upgrade --install $ReleaseName bitnami/redis-cluster `
    --namespace $Namespace `
    --version "11.*" `
    -f $ValuesFile

Write-Host "Waiting for Redis Cluster StatefulSet pods to become Ready..."
kubectl wait --for=condition=Ready pod `
    -l "app.kubernetes.io/instance=$ReleaseName" `
    -n $Namespace `
    --timeout=300s

Write-Host "Verifying Redis Cluster slot health..."
$clusterInfo = kubectl exec -n $Namespace "$ReleaseName-0" -- sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli cluster info'
Write-Host $clusterInfo

if (-not ($clusterInfo -match "cluster_state:ok")) {
    Write-Error "Redis Cluster is not in 'cluster_state:ok'."
    exit 1
}

if (-not ($clusterInfo -match "cluster_slots_assigned:16384")) {
    Write-Error "Expected 16384 assigned cluster slots."
    exit 1
}

Write-Host "SUCCESS: Redis Cluster '$ReleaseName' is healthy with all 16,384 slots assigned."
