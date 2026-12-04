#!/usr/bin/env python3
"""Synchronize non-sensitive environment variables from .env.prod to Helm values.yaml.

Usage:
    python scripts/sync_env_to_deployments.py --sync
    python scripts/sync_env_to_deployments.py --check-only
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any, TextIO

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from internal.telemetry.logging import redact_sensitive_fields  # noqa: E402

# Ensure clean UTF-8 output on Windows consoles and Git hooks.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

ENV_PROD_PATH = REPO_ROOT / ".env.prod"
VALUES_YAML_PATH = REPO_ROOT / "deployments" / "helm" / "values.yaml"

SENSITIVE_KEY_MARKERS = ("PASSWORD", "SECRET", "TOKEN", "KEY")
SECRET_BACKED_KEYS = frozenset({"REDIS_URL"})


def _emit_json(stream: TextIO, level: str, event: str, **fields: Any) -> None:
    """Emit a single structured JSON log line with sensitive-field redaction."""
    record = redact_sensitive_fields(None, level, {"level": level, "event": event, **fields})
    stream.write(json.dumps(dict(record), ensure_ascii=False) + "\n")


def is_sensitive_key(key: str) -> bool:
    """Return True if the environment variable name indicates a credential or secret."""
    upper_key = key.upper()
    if upper_key in SECRET_BACKED_KEYS:
        return True
    return any(marker in upper_key for marker in SENSITIVE_KEY_MARKERS)


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse a dotenv file into an ordered mapping of non-sensitive string values."""
    env_vars: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()

        if not key or is_sensitive_key(key):
            continue

        if len(value) >= 2 and (
            (value.startswith('"') and value.endswith('"'))
            or (value.startswith("'") and value.endswith("'"))
        ):
            value = value[1:-1]

        env_vars[key] = value
    return env_vars


def build_expected_env(
    env_from_prod: dict[str, str], existing_env: dict[str, object]
) -> dict[str, object]:
    """Build the target .Values.env mapping while preserving secretName."""
    expected: dict[str, object] = {}
    if "secretName" in existing_env:
        expected["secretName"] = existing_env["secretName"]
    for key, value in env_from_prod.items():
        if key == "secretName":
            continue
        expected[key] = value
    return expected


def compute_drift(expected: dict[str, object], actual: dict[str, object]) -> list[str]:
    """Return human-readable drift descriptions between expected and actual env maps."""
    diffs: list[str] = []
    for key, exp_val in expected.items():
        exp_repr = "[REDACTED]" if is_sensitive_key(key) else repr(exp_val)
        if key not in actual:
            diffs.append(f"  + missing in values.yaml: {key}={exp_repr}")
        elif actual[key] != exp_val:
            act_repr = "[REDACTED]" if is_sensitive_key(key) else repr(actual[key])
            diffs.append(
                f"  ~ value mismatch for {key}: "
                f"values.yaml={act_repr} vs .env.prod={exp_repr}"
            )
    for key in actual:
        if key not in expected:
            act_repr = "[REDACTED]" if is_sensitive_key(key) else repr(actual[key])
            diffs.append(f"  - extra key in values.yaml: {key}={act_repr}")
    return diffs


def render_env_block(expected_env: dict[str, object]) -> str:
    """Render the top-level `env:` YAML block with double-quoted string values."""
    lines = ["env:"]
    for key, val in expected_env.items():
        if val is None:
            lines.append(f"  {key}: null")
        else:
            lines.append(f"  {key}: {json.dumps(str(val), ensure_ascii=False)}")
    return "\n".join(lines) + "\n"


def update_values_yaml(values_text: str, expected_env: dict[str, object]) -> str:
    """Replace or append only the top-level `env:` block in values.yaml, preserving all else."""
    new_env_block = render_env_block(expected_env)
    # Match top-level `env:` block up to the next top-level key or end of file.
    pattern = re.compile(r"(?ms)^env:[ \t]*(?:#[^\n]*)?(?:\n(?:[ \t]+[^\n]*|[ \t]*))*(?:\n|\Z)")
    if pattern.search(values_text):
        updated = pattern.sub(lambda _match: new_env_block, values_text, count=1)
    else:
        if values_text.endswith("\n\n"):
            separator = ""
        elif values_text.endswith("\n"):
            separator = "\n"
        else:
            separator = "\n\n"
        updated = f"{values_text}{separator}{new_env_block}"
    return updated


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Sync or validate .env.prod against deployments/helm/values.yaml."
    )
    mode_group = parser.add_mutually_exclusive_group(required=True)
    mode_group.add_argument(
        "--sync",
        action="store_true",
        help="Update deployments/helm/values.yaml from .env.prod.",
    )
    mode_group.add_argument(
        "--check-only",
        action="store_true",
        help="Exit 0 if deployments/helm/values.yaml matches .env.prod, else exit 1.",
    )
    args = parser.parse_args()

    if not VALUES_YAML_PATH.exists():
        _emit_json(
            sys.stderr,
            "error",
            "missing_helm_values_file",
            path=str(VALUES_YAML_PATH),
        )
        return 1

    if not ENV_PROD_PATH.exists():
        if args.check_only:
            _emit_json(
                sys.stdout,
                "info",
                "env_drift_check_skipped",
                reason="missing_local_env_prod",
                file=ENV_PROD_PATH.name,
            )
            return 0
        _emit_json(
            sys.stderr,
            "error",
            "missing_source_env_file",
            path=str(ENV_PROD_PATH),
        )
        return 1

    values_text = VALUES_YAML_PATH.read_text(encoding="utf-8")
    parsed_values = yaml.safe_load(values_text) or {}
    if not isinstance(parsed_values, dict):
        _emit_json(
            sys.stderr,
            "error",
            "invalid_helm_values_mapping",
            path="deployments/helm/values.yaml",
        )
        return 1

    existing_env_raw = parsed_values.get("env")
    existing_env: dict[str, object] = existing_env_raw if isinstance(existing_env_raw, dict) else {}

    env_from_prod = parse_env_file(ENV_PROD_PATH)
    expected_env = build_expected_env(env_from_prod, existing_env)

    if args.check_only:
        diffs = compute_drift(expected_env, existing_env)
        if diffs:
            _emit_json(
                sys.stderr,
                "error",
                "env_drift_detected",
                diffs=diffs,
                remediation="python scripts/sync_env_to_deployments.py --sync",
            )
            return 1
        _emit_json(
            sys.stdout,
            "info",
            "env_in_sync",
            key_count=len(expected_env),
            path="deployments/helm/values.yaml",
        )
        return 0

    updated_text = update_values_yaml(values_text, expected_env)
    re_parsed = yaml.safe_load(updated_text)
    if not isinstance(re_parsed, dict) or re_parsed.get("env") != expected_env:
        _emit_json(
            sys.stderr,
            "error",
            "helm_values_verification_failed",
            path="deployments/helm/values.yaml",
        )
        return 1

    VALUES_YAML_PATH.write_text(updated_text, encoding="utf-8")
    rel_path = VALUES_YAML_PATH.relative_to(REPO_ROOT)
    _emit_json(
        sys.stdout,
        "info",
        "env_synced",
        path=str(rel_path),
        key_count=len(expected_env),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
