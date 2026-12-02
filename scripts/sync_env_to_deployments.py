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

import yaml

# Ensure clean UTF-8 output on Windows consoles and Git hooks.
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

REPO_ROOT = Path(__file__).resolve().parent.parent
ENV_PROD_PATH = REPO_ROOT / ".env.prod"
VALUES_YAML_PATH = REPO_ROOT / "deployments" / "helm" / "values.yaml"

SENSITIVE_KEY_MARKERS = ("PASSWORD", "SECRET", "TOKEN", "KEY")


def is_sensitive_key(key: str) -> bool:
    """Return True if the environment variable name indicates a credential or secret."""
    upper_key = key.upper()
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


def compute_drift(
    expected: dict[str, object], actual: dict[str, object]
) -> list[str]:
    """Return human-readable drift descriptions between expected and actual env maps."""
    diffs: list[str] = []
    for key, exp_val in expected.items():
        if key not in actual:
            diffs.append(f"  + missing in values.yaml: {key}={exp_val!r}")
        elif actual[key] != exp_val:
            diffs.append(
                f"  ~ value mismatch for {key}: "
                f"values.yaml={actual[key]!r} vs .env.prod={exp_val!r}"
            )
    for key in actual:
        if key not in expected:
            diffs.append(f"  - extra key in values.yaml: {key}={actual[key]!r}")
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
    pattern = re.compile(
        r"(?ms)^env:[ \t]*(?:#[^\n]*)?\n(?:(?:[ \t]+[^\n]*|[ \t]*)\n)*"
    )
    if pattern.search(values_text):
        updated = pattern.sub(new_env_block, values_text, count=1)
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
        print(f"ERROR: Missing Helm values file: {VALUES_YAML_PATH}", file=sys.stderr)
        return 1

    if not ENV_PROD_PATH.exists():
        if args.check_only:
            print(
                f"SKIP: {ENV_PROD_PATH.name} not found "
                "(gitignored local file); skipping drift check."
            )
            return 0
        print(f"ERROR: Missing source env file: {ENV_PROD_PATH}", file=sys.stderr)
        return 1

    values_text = VALUES_YAML_PATH.read_text(encoding="utf-8")
    parsed_values = yaml.safe_load(values_text) or {}
    if not isinstance(parsed_values, dict):
        print("ERROR: deployments/helm/values.yaml must be a YAML mapping.", file=sys.stderr)
        return 1

    existing_env_raw = parsed_values.get("env")
    existing_env: dict[str, object] = (
        existing_env_raw if isinstance(existing_env_raw, dict) else {}
    )

    env_from_prod = parse_env_file(ENV_PROD_PATH)
    expected_env = build_expected_env(env_from_prod, existing_env)

    if args.check_only:
        diffs = compute_drift(expected_env, existing_env)
        if diffs:
            print(
                "ERROR: Environment drift detected between "
                ".env.prod and deployments/helm/values.yaml:",
                file=sys.stderr,
            )
            for diff in diffs:
                print(diff, file=sys.stderr)
            print(
                "\nRun 'python scripts/sync_env_to_deployments.py --sync' to update values.yaml.",
                file=sys.stderr,
            )
            return 1
        print(
            "OK: deployments/helm/values.yaml is in sync "
            f"with .env.prod ({len(expected_env)} keys)."
        )
        return 0

    updated_text = update_values_yaml(values_text, expected_env)
    re_parsed = yaml.safe_load(updated_text)
    if not isinstance(re_parsed, dict) or re_parsed.get("env") != expected_env:
        print("ERROR: Verification of updated values.yaml failed.", file=sys.stderr)
        return 1

    VALUES_YAML_PATH.write_text(updated_text, encoding="utf-8")
    rel_path = VALUES_YAML_PATH.relative_to(REPO_ROOT)
    print(f"SYNCED: Updated {rel_path} with {len(expected_env)} keys from .env.prod.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
