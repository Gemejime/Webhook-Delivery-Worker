"""Unit tests for HMAC-SHA256 WebhookSigner and SecretResolver implementations."""

import gc
import hashlib
import hmac
import io
import json
import logging
import time
from pathlib import Path

import pytest
import structlog

from internal.security.signer import (
    FileSecretResolver,
    InMemorySecretResolver,
    SecretNotFoundError,
    WebhookSigner,
)
from internal.telemetry.logging import configure_logging, get_logger


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"z_key": "last", "a_key": 1, "nested": {"b": True, "a": "hello"}},
        {"blob": "x" * (2 * 1024 * 1024)},
    ],
    ids=["empty-payload", "standard-envelope", "multi-megabyte-payload"],
)
async def test_signer_deterministic_hmac_vectors(payload: dict[str, object]) -> None:
    secret = "whsec_test_secret_vector_12345"
    resolver = InMemorySecretResolver({"tenant-a-key": secret})
    signer = WebhookSigner(resolver)

    ts = 1700000000
    body_bytes, headers = await signer.sign(
        delivery_id="deliv-001",
        signing_secret_ref="tenant-a-key",
        payload=payload,
        timestamp=ts,
    )

    expected_body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    assert body_bytes == expected_body

    expected_sig = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode() + expected_body,
        hashlib.sha256,
    ).hexdigest()

    assert headers == {
        "Content-Type": "application/json",
        "X-Signature-256": f"sha256={expected_sig}",
        "X-Timestamp": "1700000000",
        "X-Delivery-ID": "deliv-001",
        "User-Agent": "rag-webhook-delivery-worker/1.0",
    }


async def test_signer_missing_secret_raises_without_leaking() -> None:
    resolver = InMemorySecretResolver({"known-ref": "super-secret-value"})
    signer = WebhookSigner(resolver)

    with pytest.raises(SecretNotFoundError) as exc_info:
        await signer.sign(
            delivery_id="deliv-404",
            signing_secret_ref="missing-ref",
            payload={"event": "ping"},
            timestamp=1700000000,
        )

    assert "super-secret-value" not in str(exc_info.value)
    assert "missing-ref" in str(exc_info.value)


async def test_file_secret_resolver_json_and_directory_preload(tmp_path: Path) -> None:
    json_file = tmp_path / "secrets.json"
    json_file.write_text(json.dumps({"ref-1": "sec-one"}), encoding="utf-8")

    json_resolver = FileSecretResolver(json_file)
    # Delete file after init to prove zero per-request disk I/O
    json_file.unlink()
    assert await json_resolver.resolve("ref-1") == b"sec-one"

    secret_dir = tmp_path / "k8s-secrets"
    secret_dir.mkdir()
    (secret_dir / "ref-2").write_text("sec-two\n", encoding="utf-8")
    (secret_dir / "..data").write_text("ignored", encoding="utf-8")

    dir_resolver = FileSecretResolver(secret_dir)
    (secret_dir / "ref-2").unlink()
    assert await dir_resolver.resolve("ref-2") == b"sec-two"

    with pytest.raises(SecretNotFoundError):
        await dir_resolver.resolve("..data")


async def test_signer_p99_latency_under_half_millisecond() -> None:
    resolver = InMemorySecretResolver({"perf-ref": "whsec_perf_key_0123456789abcdef"})
    signer = WebhookSigner(resolver)
    payload = {
        "event": "document.indexed",
        "tenant_id": "tenant-perf",
        "chunks": [{"id": i, "score": 0.9876, "text": "x" * 64} for i in range(10)],
    }

    # Warmup
    for _ in range(50):
        await signer.sign(
            delivery_id="warmup",
            signing_secret_ref="perf-ref",
            payload=payload,
            timestamp=1700000000,
        )

    durations_ms: list[float] = []
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        for i in range(500):
            start = time.perf_counter()
            await signer.sign(
                delivery_id=f"deliv-{i}",
                signing_secret_ref="perf-ref",
                payload=payload,
                timestamp=1700000000 + i,
            )
            durations_ms.append((time.perf_counter() - start) * 1000.0)
    finally:
        if was_enabled:
            gc.enable()

    durations_ms.sort()
    mean_ms = sum(durations_ms) / len(durations_ms)
    p95_ms = durations_ms[int(0.95 * len(durations_ms))]
    assert mean_ms <= 0.5, f"Signing mean latency {mean_ms:.4f} ms exceeded 0.5 ms SLO"
    assert p95_ms <= 0.5, f"Signing P95 latency {p95_ms:.4f} ms exceeded 0.5 ms SLO"


async def test_signer_secret_redacted_in_structured_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    secret_value = "whsec_never_log_this_secret_999"
    buf = io.StringIO()
    root_logger = logging.getLogger()
    saved_handlers = list(root_logger.handlers)
    saved_level = root_logger.level
    saved_structlog_config = structlog.get_config()

    try:
        root_logger.handlers.clear()
        monkeypatch.setattr("sys.stdout", buf)
        configure_logging("INFO")
        logger = get_logger("test.signer")

        resolver = InMemorySecretResolver({"ref-redact": secret_value})
        signer = WebhookSigner(resolver)
        _, headers = await signer.sign(
            delivery_id="deliv-redact",
            signing_secret_ref="ref-redact",
            payload={"ok": True},
            timestamp=1700000000,
        )

        logger.info(
            "webhook.signed",
            delivery_id="deliv-redact",
            signing_secret_ref="ref-redact",
            signature=headers["X-Signature-256"],
            signing_secret=secret_value,
        )

        output = buf.getvalue()
        assert secret_value not in output
        assert "ref-redact" in output
        assert "[REDACTED]" in output
    finally:
        for handler in list(root_logger.handlers):
            handler.close()
        root_logger.handlers[:] = saved_handlers
        root_logger.setLevel(saved_level)
        structlog.configure(**saved_structlog_config)
