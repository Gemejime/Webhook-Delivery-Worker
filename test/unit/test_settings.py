"""Unit tests for .env.example completeness and .env runtime configuration overrides."""

import re
import socket
from pathlib import Path
from typing import Any

import httpx
import pytest

from api.schema.delivery_task import DeliveryTask
from internal.config.settings import Settings, get_settings
from internal.consumer.tenant_bucket import TenantBucketManager
from internal.dlq.publisher import DLQPublisher
from internal.retry.zset_scheduler import ZSetRetryScheduler
from internal.security.signer import InMemorySecretResolver, WebhookSigner
from internal.transport.client_pool import WebhookClientPool
from internal.transport.response_guard import BoundedResponse
from test.unit.test_worker_handler import WebhookDeliveryHandler


class _FakeRedis:
    def __init__(self) -> None:
        self.zadd_calls: list[tuple[str, dict[Any, float]]] = []
        self.xadd_calls: list[tuple[str, dict[Any, Any]]] = []

    async def zadd(
        self,
        name: str,
        mapping: dict[Any, float],
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        incr: bool = False,
    ) -> int:
        self.zadd_calls.append((name, mapping))
        return 1

    async def zcard(self, name: str) -> int:
        return len(self.zadd_calls)

    async def xadd(self, name: str, fields: dict[Any, Any], **kwargs: Any) -> str:
        self.xadd_calls.append((name, fields))
        return "1-0"


class _FakeClientPool:
    def __init__(self, status_code: int = 200) -> None:
        self._status_code = status_code

    async def post_webhook(
        self,
        url: str,
        *,
        content: bytes,
        headers: dict[str, str],
        max_response_bytes: int | None = None,
    ) -> BoundedResponse:
        return BoundedResponse(
            status_code=self._status_code,
            body=b"ok",
            headers=httpx.Headers({}),
            bytes_read=2,
        )


ROOT = Path(__file__).resolve().parents[2]
ENV_EXAMPLE_PATH = ROOT / ".env.example"


def _extract_env_example_keys(path: Path) -> set[str]:
    keys: set[str] = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        match = re.match(r"^#?\s*([A-Z][A-Z0-9_]+)=", stripped)
        if match:
            keys.add(match.group(1))
    return keys


def test_env_example_contains_all_settings_fields() -> None:
    assert ENV_EXAMPLE_PATH.exists(), ".env.example must exist at repository root"
    documented_keys = _extract_env_example_keys(ENV_EXAMPLE_PATH)
    missing = set(Settings.model_fields) - documented_keys
    assert not missing, f"Settings fields missing from .env.example: {sorted(missing)}"


def test_env_file_overrides_settings_and_client_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "SERVICE_NAME=custom-webhook-worker",
                "LOG_LEVEL=DEBUG",
                "REDIS_URL=redis://redis.internal:6380/2",
                "STREAM_KEY=custom:stream",
                "CONSUMER_GROUP=custom-group",
                "CONSUMER_NAME=",
                "SIGNING_SECRETS_PATH=",
                "MAX_RETRIES=2",
                "RESPONSE_MAX_BYTES=32768",
                "HTTP_KEEPALIVE_EXPIRY_SECONDS=5.0",
                "POLLER_BATCH_SIZE=250",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    for field_name in Settings.model_fields:
        monkeypatch.delenv(field_name, raising=False)
    get_settings.cache_clear()
    try:
        cfg = Settings(_env_file=env_file)
        assert cfg.SERVICE_NAME == "custom-webhook-worker"
        assert cfg.LOG_LEVEL == "DEBUG"
        assert cfg.REDIS_URL == "redis://redis.internal:6380/2"
        assert cfg.STREAM_KEY == "custom:stream"
        assert cfg.CONSUMER_GROUP == "custom-group"
        assert socket.gethostname() == cfg.CONSUMER_NAME
        assert cfg.SIGNING_SECRETS_PATH is None
        assert cfg.MAX_RETRIES == 2
        assert cfg.RESPONSE_MAX_BYTES == 32768
        assert cfg.HTTP_KEEPALIVE_EXPIRY_SECONDS == 5.0
        assert cfg.POLLER_BATCH_SIZE == 250

        pool = WebhookClientPool(settings=cfg)
        assert pool.transport._pool._keepalive_expiry == 5.0
    finally:
        get_settings.cache_clear()


def test_create_redis_client_cluster_preserves_scheme_and_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import internal.queue.redis_client as rc

    captured: dict[str, Any] = {}

    class _FakeCluster:
        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(rc, "RedisCluster", _FakeCluster)

    cfg_tls = Settings(
        REDIS_URL="rediss://acl%2Buser:p%40ss%2F1@redis.internal:6379/0",
        REDIS_CLUSTER_ADDRS="node-0:6379,node-1:6379",
        REDIS_PASSWORD=None,
    )
    rc.create_redis_client(cfg_tls)
    assert captured["ssl"] is True
    assert captured["username"] == "acl+user"
    assert captured["password"] == "p@ss/1"

    captured.clear()
    cfg_plain_override = Settings(
        REDIS_URL="redis://acluser:ignored@redis.internal:6379/0",
        REDIS_CLUSTER_ADDRS="node-0:6379",
        REDIS_PASSWORD="literal%40password",
    )
    rc.create_redis_client(cfg_plain_override)
    assert captured["ssl"] is False
    assert captured["username"] == "acluser"
    assert captured["password"] == "literal%40password"


def test_sync_env_handles_eof_without_newline_and_redacts_sensitive_drift() -> None:
    from scripts.sync_env_to_deployments import compute_drift, update_values_yaml

    raw_no_newline = 'replicaCount: 3\nenv:\n  LOG_LEVEL: "INFO"'
    updated = update_values_yaml(raw_no_newline, {"LOG_LEVEL": "DEBUG"})
    assert updated == 'replicaCount: 3\nenv:\n  LOG_LEVEL: "DEBUG"\n'

    diffs = compute_drift(
        {"LOG_LEVEL": "INFO"},
        {"LOG_LEVEL": "INFO", "REDIS_URL": "redis://:super-secret@host:6379/0"},
    )
    assert len(diffs) == 1
    assert "super-secret" not in diffs[0]
    assert "[REDACTED]" in diffs[0]


@pytest.mark.asyncio
async def test_handler_respects_settings_max_retries() -> None:
    redis = _FakeRedis()
    handler = WebhookDeliveryHandler(
        tenant_bucket=TenantBucketManager(capacity=10, refill_rate=10.0, max_inflight=5),
        signer=WebhookSigner(InMemorySecretResolver({"ref-1": b"secret"})),
        client_pool=_FakeClientPool(status_code=503),  # type: ignore[arg-type]
        retry_scheduler=ZSetRetryScheduler(redis_client=redis),
        dlq_publisher=DLQPublisher(redis_client=redis),
        max_retries=2,
    )
    task = DeliveryTask(
        delivery_id="del-max-retries-1",
        tenant_id="tenant-1",
        target_url="https://hooks.example.com/webhook",
        event_type="document.indexed",
        payload={"doc_id": "1"},
        signing_secret_ref="ref-1",
        attempt=2,
        max_retries=5,
        trace_id="trace-1",
    )

    result = await handler.handle(task)

    assert result.status == "dlq_fatal"
    assert result.failure_reason == "max_retries_exceeded"
    assert redis.zadd_calls == []
    assert any(stream == "webhook:delivery:dlq" for stream, _fields in redis.xadd_calls)
