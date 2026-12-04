"""Unit tests validating Dockerfile, Helm chart, NetworkPolicy, KEDA, and ArgoCD manifests."""

import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
HELM_DIR = ROOT / "deployments" / "helm"
DOCKERFILE = ROOT / "deployments" / "docker" / "Dockerfile"


def test_dockerfile_hardening_invariants() -> None:
    text = DOCKERFILE.read_text(encoding="utf-8")
    assert "FROM python:3.12-slim AS builder" in text
    assert "FROM python:3.12-slim AS runtime" in text
    assert "/opt/venv/bin/pip install --no-cache-dir ." in text
    assert "PYTHONUNBUFFERED=1" in text
    assert "PYTHONDONTWRITEBYTECODE=1" in text
    assert "PYTHONPATH=/app" in text
    assert 'PATH="/opt/venv/bin:$PATH"' in text
    assert "USER 65532:65532" in text
    assert "EXPOSE 8080" in text
    assert 'ENTRYPOINT ["/opt/venv/bin/python", "-m", "cmd.worker.main"]' in text
    # Verify shells and package managers are stripped from the runtime image
    for shell_path in ("/bin/sh", "/bin/bash", "/bin/dash", "/usr/bin/apt*"):
        assert shell_path in text


def test_helm_chart_and_values_invariants() -> None:
    chart = yaml.safe_load((HELM_DIR / "Chart.yaml").read_text(encoding="utf-8"))
    assert chart["apiVersion"] == "v2"
    assert chart["name"] == "rag-webhook-delivery-worker"
    assert chart["version"] == "0.1.0"
    assert chart["appVersion"] == "0.1.0"

    values = yaml.safe_load((HELM_DIR / "values.yaml").read_text(encoding="utf-8"))
    assert values["resources"]["requests"] == {"cpu": "500m", "memory": "512Mi"}
    assert values["resources"]["limits"] == {"cpu": "2000m", "memory": "1.5Gi"}

    assert values["podSecurityContext"]["runAsNonRoot"] is True
    assert values["podSecurityContext"]["runAsUser"] == 65532
    sc = values["securityContext"]
    assert sc["runAsNonRoot"] is True
    assert sc["runAsUser"] == 65532
    assert sc["readOnlyRootFilesystem"] is True
    assert sc["allowPrivilegeEscalation"] is False
    assert sc["capabilities"]["drop"] == ["ALL"]

    imdsv2 = values["egressDmz"]["awsImdsV2"]
    assert imdsv2["httpTokens"] == "required"
    assert imdsv2["httpPutResponseHopLimit"] == 1

    keda = values["keda"]
    assert keda["minReplicaCount"] == 3
    assert keda["maxReplicaCount"] == 24
    assert keda["lagCount"] == "100"
    assert keda["stream"] == "{webhook}:delivery:stream"
    assert keda["consumerGroup"] == "rag-webhook-delivery-workers"

    assert values["rollout"]["enabled"] is False

    blocked_cidrs = set(values["networkPolicy"]["publicNatExceptCidrs"])
    assert {
        "10.0.0.0/8",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "169.254.0.0/16",
        "100.64.0.0/10",
    }.issubset(blocked_cidrs)

    # Ensure no inline Redis credentials exist anywhere in values or templates
    for yaml_file in [HELM_DIR / "values.yaml", *sorted((HELM_DIR / "templates").glob("*.yaml"))]:
        raw = yaml_file.read_text(encoding="utf-8")
        assert not re.search(r"redis://[^/\s]*:[^@\s]+@", raw), f"Inline creds in {yaml_file}"


def test_argocd_application_manifest() -> None:
    app = yaml.safe_load(
        (ROOT / "deployments" / "argocd" / "application.yaml").read_text(encoding="utf-8")
    )
    assert app["apiVersion"] == "argoproj.io/v1alpha1"
    assert app["kind"] == "Application"
    assert app["spec"]["source"]["path"] == "deployments/helm"

    params = {p["name"]: p["value"] for p in app["spec"]["source"]["helm"]["parameters"]}
    assert params["rollout.enabled"] == "true"

    sync_options = app["spec"]["syncPolicy"]["syncOptions"]
    assert "RespectIgnoreDifferences=true" in sync_options

    ignore_diffs = {
        (d["group"], d["kind"]): d["jsonPointers"] for d in app["spec"]["ignoreDifferences"]
    }
    assert "/spec/replicas" in ignore_diffs[("apps", "Deployment")]
    assert "/spec/replicas" in ignore_diffs[("argoproj.io", "Rollout")]


def test_helm_templates_structural_invariants() -> None:
    templates_dir = HELM_DIR / "templates"
    required_files = {
        "_helpers.tpl",
        "deployment.yaml",
        "service.yaml",
        "rollout.yaml",
        "analysistemplate.yaml",
        "networkpolicy.yaml",
        "scaledobject.yaml",
        "triggerauthentication.yaml",
    }
    assert required_files.issubset({p.name for p in templates_dir.iterdir()})

    deploy_text = (templates_dir / "deployment.yaml").read_text(encoding="utf-8")
    assert "cmd.delayed_poller.main" in deploy_text
    assert "secretKeyRef" in deploy_text
    assert "/healthz" in deploy_text
    assert "/ready" in deploy_text

    netpol_text = (templates_dir / "networkpolicy.yaml").read_text(encoding="utf-8")
    assert "delayed-poller" in netpol_text
    assert "0.0.0.0/0" in netpol_text

    scaled_text = (templates_dir / "scaledobject.yaml").read_text(encoding="utf-8")
    assert "redis-streams" in scaled_text
    assert "lagCount" in scaled_text
    assert "pendingEntriesCount" not in scaled_text
    assert "argoproj.io/v1alpha1" in scaled_text
    assert "apps/v1" in scaled_text


@pytest.mark.parametrize("rollout_enabled", [False, True])
def test_helm_template_renders_valid_manifests(rollout_enabled: bool) -> None:
    helm_bin = shutil.which("helm")
    if helm_bin is None:
        pytest.skip("helm CLI not installed in local environment")

    proc = subprocess.run(
        [
            helm_bin,
            "template",
            "rag-webhook",
            str(HELM_DIR),
            "--set",
            f"rollout.enabled={'true' if rollout_enabled else 'false'}",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    docs: list[dict[str, Any]] = [
        doc for doc in yaml.safe_load_all(proc.stdout) if isinstance(doc, dict)
    ]
    by_kind: dict[str, list[dict[str, Any]]] = {}
    for doc in docs:
        by_kind.setdefault(doc["kind"], []).append(doc)

    # Worker Deployment vs Rollout toggle
    if rollout_enabled:
        assert len(by_kind.get("Rollout", [])) == 1
        assert len(by_kind.get("AnalysisTemplate", [])) == 1
        # Only delayed-poller Deployment exists when rollout.enabled=true
        assert len(by_kind.get("Deployment", [])) == 1
        assert by_kind["ScaledObject"][0]["spec"]["scaleTargetRef"]["kind"] == "Rollout"
    else:
        assert "Rollout" not in by_kind
        assert "AnalysisTemplate" not in by_kind
        # Worker + delayed-poller Deployments
        assert len(by_kind.get("Deployment", [])) == 2
        assert by_kind["ScaledObject"][0]["spec"]["scaleTargetRef"]["kind"] == "Deployment"

    # delayed-poller must not expose :8080 HTTP probes
    poller_deployments = [
        d for d in by_kind["Deployment"] if d["metadata"]["name"].endswith("-delayed-poller")
    ]
    assert len(poller_deployments) == 1
    poller_container = poller_deployments[0]["spec"]["template"]["spec"]["containers"][0]
    assert "livenessProbe" not in poller_container
    assert "readinessProbe" not in poller_container
    assert "ports" not in poller_container

    # NetworkPolicies: worker has public NAT blocklist; delayed-poller has no 0.0.0.0/0 egress
    netpols = {np["metadata"]["name"]: np for np in by_kind["NetworkPolicy"]}
    poller_np = next(np for name, np in netpols.items() if name.endswith("-delayed-poller"))
    assert poller_np["spec"]["ingress"] == []
    for egress_rule in poller_np["spec"]["egress"]:
        for peer in egress_rule.get("to", []):
            assert "ipBlock" not in peer
