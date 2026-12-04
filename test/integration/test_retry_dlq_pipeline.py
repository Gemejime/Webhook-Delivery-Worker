"""Integration tests for Redis 7.2 Stream -> ZSET retry -> Lua poller -> DLQ pipeline."""

import importlib.util
import os
import sys
import time
from pathlib import Path
from types import ModuleType

import httpx
import pytest
from redis.asyncio import Redis

from api.schema.delivery_task import DeliveryTask
from internal.consumer.stream_consumer import StreamConsumer
from internal.consumer.tenant_bucket import TenantBucketManager
from internal.dlq.publisher import DLQPublisher
from internal.retry.zset_scheduler import ZSetRetryScheduler
from internal.security.signer import InMemorySecretResolver, WebhookSigner
from internal.transport.response_guard import BoundedResponse


def _load_module(name: str, rel_path: str) -> ModuleType:
    if name in sys.modules:
        return sys.modules[name]
    path = Path(__file__).resolve().parents[2] / rel_path
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


_poller_mod = _load_module("delayed_poller_main", "cmd/delayed_poller/main.py")
_worker_mod = _load_module("worker_main", "cmd/worker/main.py")
DelayedRetryPoller = _poller_mod.DelayedRetryPoller
WebhookDeliveryHandler = _worker_mod.WebhookDeliveryHandler


class _SequencePool:
    def __init__(self, statuses: list[int]) -> None:
        self._statuses = list(statuses)

    async def post_webhook(
        self,
        url: str,
        *,
        content: bytes,
        headers: dict[str, str],
        max_response_bytes: int | None = None,
    ) -> BoundedResponse:
        status = self._statuses.pop(0)
        return BoundedResponse(
            status_code=status, body=b"resp", headers=httpx.Headers({}), bytes_read=4
        )


def _get_redis_url_or_skip() -> str:
    env_url = os.environ.get("REDIS_URL")
    if env_url:
        return env_url
    try:
        from testcontainers.redis import RedisContainer

        container = RedisContainer("redis:7.2-alpine")
        container.start()
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        return f"redis://{host}:{port}/0"
    except Exception as exc:
        pytest.skip(f"Redis integration environment unavailable: {exc}")


async def test_retry_zset_lua_poller_and_dlq_round_trip() -> None:
    redis_url = _get_redis_url_or_skip()
    redis = Redis.from_url(redis_url, decode_responses=False)
    suffix = str(int(time.time() * 1000))
    stream_key = f"test:webhook:delivery:stream:{suffix}"
    retry_zset_key = f"test:webhook:retry:zset:{suffix}"
    dlq_key = f"test:webhook:delivery:dlq:{suffix}"
    audit_key = f"test:webhook:audit:stream:{suffix}"
    group = f"test-group-{suffix}"

    try:
        task = DeliveryTask(
            delivery_id=f"deliv-{suffix}",
            tenant_id="tenant-int",
            target_url="https://hooks.example.com/int",
            event_type="document.indexed",
            payload={"ok": True},
            signing_secret_ref="ref-1",
            attempt=0,
            max_retries=1,
            trace_id=f"trace-{suffix}",
        )
        await redis.xadd(stream_key, {"task": task.model_dump_json()})

        handler = WebhookDeliveryHandler(
            tenant_bucket=TenantBucketManager(),
            signer=WebhookSigner(InMemorySecretResolver({"ref-1": "whsec_int"})),
            client_pool=_SequencePool([503, 503]),
            retry_scheduler=ZSetRetryScheduler(
                redis_client=redis,
                zset_key=retry_zset_key,
                base_seconds=0.01,
                max_seconds=0.01,
            ),
            dlq_publisher=DLQPublisher(
                redis_client=redis,
                dlq_stream_key=dlq_key,
                audit_stream_key=audit_key,
            ),
        )
        consumer = StreamConsumer(
            redis_client=redis,
            handler=handler,
            stream_key=stream_key,
            consumer_group=group,
            consumer_name="worker-int",
            read_count=10,
            block_ms=100,
        )
        await consumer.ensure_consumer_group()

        # First delivery (503) -> scheduled to ZSET and XACKed immediately
        await consumer.run_once()
        await consumer.drain()

        pending = await redis.xpending(stream_key, group)
        assert pending["pending"] == 0
        assert await redis.zcard(retry_zset_key) == 1

        # Poller atomically moves due item back to stream
        poller = DelayedRetryPoller(
            redis_client=redis,
            zset_key=retry_zset_key,
            stream_key=stream_key,
            clock=lambda: time.time() + 5.0,
        )
        moved = await poller.poll_once()
        assert moved == 1
        assert await redis.zcard(retry_zset_key) == 0

        # Second delivery (503, attempt=1 == max_retries) -> routed to DLQ & audit
        await consumer.run_once()
        await consumer.drain()

        assert await redis.xlen(dlq_key) == 1
        assert await redis.xlen(audit_key) == 2
    finally:
        await redis.delete(stream_key, retry_zset_key, dlq_key, audit_key)
        await redis.aclose()
