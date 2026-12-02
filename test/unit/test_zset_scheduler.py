"""Unit tests for Redis ZSET delayed retry scheduler."""

from collections.abc import Mapping
from typing import Any

import pytest

from api.schema.delivery_task import DeliveryTask
from internal.retry.zset_scheduler import ZSetRetryScheduler


class FakeZSetRedis:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[Any, float]]] = []

    async def zadd(
        self,
        name: str,
        mapping: Mapping[Any, float],
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        incr: bool = False,
    ) -> int:
        self.calls.append((name, dict(mapping)))
        return len(mapping)

    async def zcard(self, name: str) -> int:
        return sum(len(m) for n, m in self.calls if n == name)


def _sample_task(*, attempt: int = 0, max_retries: int = 5) -> DeliveryTask:
    return DeliveryTask(
        delivery_id="deliv-123",
        tenant_id="tenant-abc",
        target_url="https://hooks.example.com/events",
        event_type="document.indexed",
        payload={"doc_id": "d-1"},
        signing_secret_ref="whsec_ref",
        attempt=attempt,
        max_retries=max_retries,
        trace_id="trace-xyz",
    )


async def test_schedule_retry_increments_attempt_and_zadds_with_epoch_score() -> None:
    redis = FakeZSetRedis()
    scheduler = ZSetRetryScheduler(
        redis_client=redis,
        zset_key="webhook:retry:zset",
        base_seconds=1.0,
        max_seconds=60.0,
        clock=lambda: 1700000000.0,
    )
    task = _sample_task(attempt=1, max_retries=5)

    updated, delay, retry_at = await scheduler.schedule_retry(task)

    assert updated.attempt == 2
    assert 0.0 <= delay <= 4.0
    assert retry_at == pytest.approx(1700000000.0 + delay, rel=0.0, abs=1e-6)
    assert len(redis.calls) == 1
    zset_key, mapping = redis.calls[0]
    assert zset_key == "webhook:retry:zset"
    serialized, score = next(iter(mapping.items()))
    assert score == pytest.approx(retry_at, rel=0.0, abs=1e-6)
    rehydrated = DeliveryTask.model_validate_json(serialized)
    assert rehydrated.attempt == 2
    assert rehydrated.delivery_id == "deliv-123"


async def test_schedule_retry_rejects_when_max_retries_exhausted() -> None:
    redis = FakeZSetRedis()
    scheduler = ZSetRetryScheduler(redis_client=redis)
    task = _sample_task(attempt=5, max_retries=5)

    with pytest.raises(ValueError, match="Cannot schedule retry"):
        await scheduler.schedule_retry(task)

    assert redis.calls == []


async def test_reschedule_throttled_does_not_burn_attempt() -> None:
    redis = FakeZSetRedis()
    scheduler = ZSetRetryScheduler(
        redis_client=redis,
        clock=lambda: 1700000100.0,
    )
    task = _sample_task(attempt=5, max_retries=5)

    rescheduled, delay, retry_at = await scheduler.reschedule_throttled(task, delay_seconds=0.25)

    assert rescheduled.attempt == 5
    assert delay == 0.25
    assert retry_at == pytest.approx(1700000100.25, rel=0.0, abs=1e-6)
    assert len(redis.calls) == 1
    _, mapping = redis.calls[0]
    serialized, score = next(iter(mapping.items()))
    assert score == pytest.approx(1700000100.25, rel=0.0, abs=1e-6)
    assert DeliveryTask.model_validate_json(serialized).attempt == 5
