"""HMAC-SHA256 webhook payload signer and local cached secret resolvers."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from pathlib import Path
from typing import Any, Protocol


class SecretNotFoundError(Exception):
    """Raised when a ``signing_secret_ref`` cannot be resolved from the secret store."""

    def __init__(self, signing_secret_ref: str) -> None:
        self.signing_secret_ref = signing_secret_ref
        super().__init__(f"Signing secret not found for ref={signing_secret_ref!r}")


class SecretResolver(Protocol):
    """Protocol for resolving ``signing_secret_ref`` keys to raw HMAC secret bytes."""

    async def resolve(self, signing_secret_ref: str) -> bytes:
        """Return UTF-8 encoded secret bytes for ``signing_secret_ref``."""
        ...


def _to_secret_bytes(value: str | bytes) -> bytes:
    if isinstance(value, bytes):
        return value
    return value.encode("utf-8")


class InMemorySecretResolver:
    """In-memory ``SecretResolver`` backed by a preloaded mapping."""

    def __init__(self, secrets: dict[str, str | bytes] | None = None) -> None:
        self._secrets: dict[str, bytes] = {
            ref: _to_secret_bytes(val) for ref, val in (secrets or {}).items()
        }

    async def resolve(self, signing_secret_ref: str) -> bytes:
        """Return cached secret bytes or raise ``SecretNotFoundError``."""
        secret = self._secrets.get(signing_secret_ref)
        if secret is None:
            raise SecretNotFoundError(signing_secret_ref)
        return secret


class FileSecretResolver:
    """Local mounted secret store preloaded into memory at startup.

    Supports either:
    - A JSON file mapping ``signing_secret_ref -> secret_value``.
    - A directory (such as a Kubernetes Secret volume mount) where each
      regular file name is a ``signing_secret_ref`` and its contents are the secret.

    Performs zero per-request disk I/O.
    """

    def __init__(self, path: str | Path) -> None:
        resolved_path = Path(path)
        self._secrets: dict[str, bytes] = {}
        self._load(resolved_path)

    def _load(self, path: Path) -> None:
        if not path.exists():
            raise FileNotFoundError(f"Signing secrets path does not exist: {path}")

        if path.is_file():
            raw = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError("Signing secrets JSON file must contain a JSON object")
            for ref, val in raw.items():
                if not isinstance(ref, str) or not isinstance(val, str):
                    raise ValueError("Signing secrets JSON entries must be string key/value pairs")
                self._secrets[ref] = val.encode("utf-8")
            return

        if path.is_dir():
            for entry in path.iterdir():
                if entry.is_file() and not entry.name.startswith("."):
                    self._secrets[entry.name] = (
                        entry.read_text(encoding="utf-8").rstrip("\r\n").encode()
                    )
            return

        raise ValueError(f"Unsupported signing secrets path type: {path}")

    async def resolve(self, signing_secret_ref: str) -> bytes:
        """Return preloaded secret bytes or raise ``SecretNotFoundError``."""
        secret = self._secrets.get(signing_secret_ref)
        if secret is None:
            raise SecretNotFoundError(signing_secret_ref)
        return secret


class WebhookSigner:
    """Deterministic JSON serializer and HMAC-SHA256 webhook header generator."""

    def __init__(
        self,
        secret_resolver: SecretResolver,
        *,
        user_agent: str = "rag-webhook-delivery-worker/1.0",
    ) -> None:
        self._secret_resolver = secret_resolver
        self._user_agent = user_agent

    async def sign(
        self,
        *,
        delivery_id: str,
        signing_secret_ref: str,
        payload: dict[str, Any],
        timestamp: int | None = None,
    ) -> tuple[bytes, dict[str, str]]:
        """Serialize ``payload`` deterministically and compute HMAC-SHA256 headers."""
        body_bytes = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        ts = timestamp if timestamp is not None else int(time.time())
        secret_bytes = await self._secret_resolver.resolve(signing_secret_ref)

        mac = hmac.new(secret_bytes, f"{ts}.".encode(), hashlib.sha256)
        mac.update(body_bytes)
        digest = mac.hexdigest()

        headers = {
            "Content-Type": "application/json",
            "X-Signature-256": f"sha256={digest}",
            "X-Timestamp": str(ts),
            "X-Delivery-ID": delivery_id,
            "User-Agent": self._user_agent,
        }
        return body_bytes, headers
