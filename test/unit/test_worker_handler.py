"""Unit tests for WebhookDeliveryHandler orchestration and FastAPI operational probes."""

import importlib.util
import sys
from collections.abc import Mapping
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
from fastapi.testclient import TestClient

from api.schema.delivery_result import DeliveryResult
from api.schema.delivery_task import DeliveryTask
from internal.consumer.tenant_bucket import TenantBucketManager
from internal.dlq.publisher import DLQPublisher
from internal.retry.zset_scheduler import ZSetRetryScheduler
from internal.security.ip_filter import SSRFBlockedError
from internal.security.signer import InMemorySecretResolver, WebhookSigner
from internal.telemetry.metrics import (
    WEBHOOK_ACTIVE_CONNECTIONS,
    WEBHOOK_DELAYED_QUEUE_DEPTH,
    WEBHOOK_DELIVERY_ATTEMPTS_TOTAL,
    WEBHOOK_RESPONSE_BOMBS_INTERCEPTED_TOTAL,
    WEBHOOK_SSRF_REJECTIONS_TOTAL,
)
from internal.transport.response_guard import BoundedResponse, ResponseBombError


def _load_worker_module() -> ModuleType:
    module_name = "worker_main"
    if module_name in sys.modules:
        return sys.modules[module_name]
    path = Path(__file__).resolve().parents[2] / "cmd" / "worker" / "main.py"
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


_worker_mod = _load_worker_module()
WebhookDeliveryHandler = _worker_mod.WebhookDeliveryHandler
WorkerState = _worker_mod.WorkerState
create_operational_app = _worker_mod.create_operational_app


class FakeRedis:
    def __init__(self, *, zcard_value: int = 7, fail_ping: bool = False) -> None:
        self.zadd_calls: list[tuple[str, dict[Any, float]]] = []
        self.xadd_calls: list[tuple[str, dict[str, str]]] = []
        self.zcard_value = zcard_value
        self.fail_ping = fail_ping

    async def ping(self) -> bool:
        if self.fail_ping:
            raise ConnectionError("redis down")
        return True

    async def zadd(
        self,
        name: str,
        mapping: Mapping[Any, float],
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        incr: bool = False,
    ) -> int:
        self.zadd_calls.append((name, dict(mapping)))
        return len(mapping)

    async def zcard(self, name: str) -> int:
        return self.zcard_value

    async def xadd(
        self,
        name: str,
        fields: Mapping[Any, Any],
        id: str = "*",  # noqa: A002
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> bytes:
        self.xadd_calls.append((name, {str(k): str(v) for k, v in fields.items()}))
        return b"1700000000000-0"


class FakeClientPool:
    def __init__(self, outcome: BoundedResponse | Exception) -> None:
        self._outcome = outcome

    async def post_webhook(
        self,
        url: str,
        *,
        content: bytes,
        headers: dict[str, str],
        max_response_bytes: int | None = None,
    ) -> BoundedResponse:
        if isinstance(self._outcome, Exception):
            raise self._outcome
        return self._outcome


def _make_task(
    *,
    attempt: int = 0,
    max_retries: int = 5,
    secret_ref: str = "valid-ref",
    tenant_id: str = "tenant-1",
) -> DeliveryTask:
    return DeliveryTask(
        delivery_id="deliv-1",
        tenant_id=tenant_id,
        target_url="https://hooks.example.com/rag",
        event_type="document.indexed",
        payload={"doc_id": "doc-42"},
        signing_secret_ref=secret_ref,
        attempt=attempt,
        max_retries=max_retries,
        trace_id="trace-1",
    )


def _build_handler(
    redis: FakeRedis,
    pool_outcome: BoundedResponse | Exception,
    *,
    bucket_capacity: int = 50,
    bucket_refill: float = 25.0,
) -> Any:
    signer = WebhookSigner(InMemorySecretResolver({"valid-ref": "whsec_test_key"}))
    bucket = TenantBucketManager(capacity=bucket_capacity, refill_rate=bucket_refill)
    scheduler = ZSetRetryScheduler(redis_client=redis, clock=lambda: 1700000000.0)
    publisher = DLQPublisher(redis_client=redis)
    return WebhookDeliveryHandler(
        tenant_bucket=bucket,
        signer=signer,
        client_pool=FakeClientPool(pool_outcome),
        retry_scheduler=scheduler,
        dlq_publisher=publisher,
        clock=lambda: 1700000000.0,
    )


async def test_handler_2xx_emits_audit_and_success_metric() -> None:
    redis = FakeRedis()
    before = WEBHOOK_DELIVERY_ATTEMPTS_TOTAL.labels(status="success")._value.get()
    handler = _build_handler(
        redis, BoundedResponse(status_code=202, body=b"ok", headers=httpx.Headers({}), bytes_read=2)
    )

    result = await handler.handle(_make_task())

    assert result.status == "success"
    assert result.http_status == 202
    assert WEBHOOK_DELIVERY_ATTEMPTS_TOTAL.labels(status="success")._value.get() == before + 1
    assert WEBHOOK_ACTIVE_CONNECTIONS._value.get() == 0
    assert len(redis.xadd_calls) == 1
    assert redis.xadd_calls[0][0] == "webhook:audit:stream"


async def test_handler_503_schedules_retry_and_emits_audit() -> None:
    redis = FakeRedis()
    handler = _build_handler(
        redis,
        BoundedResponse(status_code=503, body=b"busy", headers=httpx.Headers({}), bytes_read=4),
    )

    result = await handler.handle(_make_task(attempt=1, max_retries=5))

    assert result.status == "retry_scheduled"
    assert result.http_status == 503
    assert result.attempt == 2
    assert len(redis.zadd_calls) == 1
    assert len(redis.xadd_calls) == 1
    assert redis.xadd_calls[0][0] == "webhook:audit:stream"


async def test_handler_exhausted_retries_routes_to_dlq() -> None:
    redis = FakeRedis()
    handler = _build_handler(
        redis,
        BoundedResponse(status_code=503, body=b"busy", headers=httpx.Headers({}), bytes_read=4),
    )

    result = await handler.handle(_make_task(attempt=5, max_retries=5))

    assert result.status == "dlq_fatal"
    assert result.failure_reason == "max_retries_exceeded"
    assert redis.zadd_calls == []
    assert [s for s, _ in redis.xadd_calls] == ["webhook:delivery:dlq", "webhook:audit:stream"]


async def test_handler_3xx_routes_to_dlq() -> None:
    redis = FakeRedis()
    handler = _build_handler(
        redis, BoundedResponse(status_code=302, body=b"", headers=httpx.Headers({}), bytes_read=0)
    )

    result = await handler.handle(_make_task())

    assert result.status == "dlq_fatal"
    assert result.failure_reason == "redirect_blocked_3xx"
    assert [s for s, _ in redis.xadd_calls] == ["webhook:delivery:dlq", "webhook:audit:stream"]


async def test_handler_ssrf_blocked_increments_metric_and_routes_to_dlq() -> None:
    redis = FakeRedis()
    before = WEBHOOK_SSRF_REJECTIONS_TOTAL.labels(reason="private_cidr")._value.get()
    handler = _build_handler(redis, SSRFBlockedError("blocked", reason="private_cidr"))

    result = await handler.handle(_make_task())

    assert result.status == "dlq_fatal"
    assert result.failure_reason == "ssrf_blocked"
    assert WEBHOOK_SSRF_REJECTIONS_TOTAL.labels(reason="private_cidr")._value.get() == before + 1
    assert [s for s, _ in redis.xadd_calls] == ["webhook:delivery:dlq", "webhook:audit:stream"]


async def test_handler_response_bomb_increments_metric_and_routes_to_dlq() -> None:
    redis = FakeRedis()
    before = WEBHOOK_RESPONSE_BOMBS_INTERCEPTED_TOTAL._value.get()
    exc = ResponseBombError(status_code=200, bytes_read=65537, max_bytes=65536)
    handler = _build_handler(redis, exc)

    result = await handler.handle(_make_task())

    assert result.status == "dlq_fatal"
    assert result.failure_reason == "response_bomb_64kb"
    assert WEBHOOK_RESPONSE_BOMBS_INTERCEPTED_TOTAL._value.get() == before + 1
    assert [s for s, _ in redis.xadd_calls] == ["webhook:delivery:dlq", "webhook:audit:stream"]


async def test_handler_secret_not_found_routes_to_dlq() -> None:
    redis = FakeRedis()
    handler = _build_handler(
        redis, BoundedResponse(status_code=200, body=b"ok", headers=httpx.Headers({}), bytes_read=2)
    )

    result = await handler.handle(_make_task(secret_ref="missing-ref"))

    assert result.status == "dlq_fatal"
    assert result.failure_reason == "secret_not_found"
    assert [s for s, _ in redis.xadd_calls] == ["webhook:delivery:dlq", "webhook:audit:stream"]


async def test_handler_tenant_bulkhead_reschedules_without_burning_attempt() -> None:
    redis = FakeRedis()
    handler = _build_handler(
        redis,
        BoundedResponse(status_code=200, body=b"ok", headers=httpx.Headers({}), bytes_read=2),
        bucket_capacity=1,
        bucket_refill=0.001,
    )

    first = await handler.handle(_make_task(attempt=0, max_retries=5))
    assert first.status == "success"

    second = await handler.handle(_make_task(attempt=5, max_retries=5))
    assert second.status == "retry_scheduled"
    assert second.failure_reason == "tenant_rate_limited"
    assert second.attempt == 5
    assert len(redis.zadd_calls) == 1
    serialized = next(iter(redis.zadd_calls[0][1].keys()))
    assert DeliveryTask.model_validate_json(serialized).attempt == 5
    assert DeliveryResult.model_validate_json(redis.xadd_calls[-1][1]["result"]).attempt == 5


def test_operational_http_endpoints() -> None:
    redis = FakeRedis(zcard_value=12)
    state = WorkerState(redis_client=redis, retry_zset_key="webhook:retry:zset")
    app = create_operational_app(state)
    client = TestClient(app)

    healthz = client.get("/healthz")
    assert healthz.status_code == 200
    assert healthz.json() == {"status": "alive"}

    ready = client.get("/ready")
    assert ready.status_code == 200
    assert ready.json() == {"status": "ready", "checks": {"redis": "ok"}}

    state.draining = True
    draining = client.get("/ready")
    assert draining.status_code == 503
    assert draining.json() == {"status": "draining"}

    state.draining = False
    redis.fail_ping = True
    not_ready = client.get("/ready")
    assert not_ready.status_code == 503
    assert not_ready.json() == {"status": "not_ready", "checks": {"redis": "error"}}

    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    assert "webhook_delayed_queue_depth" in metrics.text
    assert WEBHOOK_DELAYED_QUEUE_DEPTH._value.get() == 12

    openapi_resp = client.get("/openapi.yaml")
    assert openapi_resp.status_code == 200
    assert "openapi: 3.1.0" in openapi_resp.text

    docs_resp = client.get("/docs")
    assert docs_resp.status_code == 200
    assert "swagger-ui" in docs_resp.text.lower()


async def test_handler_outbox_recovers_audit_without_repeating_post_or_retry() -> None:
    import pytest

    class _CountingPool(FakeClientPool):
        def __init__(self, outcome: BoundedResponse) -> None:
            super().__init__(outcome)
            self.calls = 0

        async def post_webhook(
            self,
            url: str,
            *,
            content: bytes,
            headers: dict[str, str],
            max_response_bytes: int | None = None,
        ) -> BoundedResponse:
            self.calls += 1
            return await super().post_webhook(
                url, content=content, headers=headers, max_response_bytes=max_response_bytes
            )

    class _FlakyAuditRedis(FakeRedis):
        def __init__(self) -> None:
            super().__init__()
            self.fail_audit = True

        async def xadd(
            self,
            name: str,
            fields: Mapping[Any, Any],
            id: str = "*",  # noqa: A002
            maxlen: int | None = None,
            approximate: bool = True,
        ) -> bytes:
            if name == "webhook:audit:stream" and self.fail_audit:
                self.fail_audit = False
                raise RuntimeError("audit write failed")
            return await super().xadd(name, fields, id=id, maxlen=maxlen, approximate=approximate)

    redis = _FlakyAuditRedis()
    pool = _CountingPool(
        BoundedResponse(status_code=503, body=b"busy", headers=httpx.Headers({}), bytes_read=4)
    )
    signer = WebhookSigner(InMemorySecretResolver({"valid-ref": "whsec_test_key"}))
    handler = WebhookDeliveryHandler(
        tenant_bucket=TenantBucketManager(capacity=50, refill_rate=25.0),
        signer=signer,
        client_pool=pool,
        retry_scheduler=ZSetRetryScheduler(redis_client=redis, clock=lambda: 1700000000.0),
        dlq_publisher=DLQPublisher(redis_client=redis),
        clock=lambda: 1700000000.0,
    )
    task = _make_task(attempt=1, max_retries=5)

    with pytest.raises(RuntimeError, match="audit write failed"):
        await handler.handle(task, entry_id="99-0")

    assert pool.calls == 1
    assert len(redis.zadd_calls) == 1
    assert redis.xadd_calls == []

    # Recovery retry with same entry_id skips both POST and ZSET reschedule
    recovered = await handler.handle(task, entry_id="99-0")
    assert recovered.status == "retry_scheduled"
    assert recovered.attempt == 2
    assert pool.calls == 1
    assert len(redis.zadd_calls) == 1
    assert [s for s, _ in redis.xadd_calls] == ["webhook:audit:stream"]
