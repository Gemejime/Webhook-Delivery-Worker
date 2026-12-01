"""Unit tests for per-tenant local token bucket and concurrency bulkhead."""

import asyncio

import pytest

from internal.consumer.tenant_bucket import (
    TenantBucketManager,
    TenantConcurrencyLimitError,
    TenantRateLimitError,
)


class _FakeClock:
    def __init__(self, now: float = 100.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_token_bucket_burst_and_refill() -> None:
    clock = _FakeClock()
    manager = TenantBucketManager(capacity=3, refill_rate=2.0, max_inflight=5, clock=clock)

    assert manager.try_acquire_token("t1") is True
    assert manager.try_acquire_token("t1") is True
    assert manager.try_acquire_token("t1") is True
    assert manager.try_acquire_token("t1") is False

    # Other tenant is isolated
    assert manager.try_acquire_token("t2") is True

    # Advance 1.0s -> 2.0 tokens refilled
    clock.advance(1.0)
    assert manager.try_acquire_token("t1") is True
    assert manager.try_acquire_token("t1") is True
    assert manager.try_acquire_token("t1") is False


async def test_acquire_rejects_when_rate_limited() -> None:
    clock = _FakeClock()
    manager = TenantBucketManager(capacity=1, refill_rate=1.0, max_inflight=5, clock=clock)

    async with manager.acquire("t1"):
        assert manager.active_inflight("t1") == 1

    assert manager.active_inflight("t1") == 0
    with pytest.raises(TenantRateLimitError):
        async with manager.acquire("t1"):
            pass


async def test_acquire_enforces_max_inflight_and_releases_on_error() -> None:
    clock = _FakeClock()
    manager = TenantBucketManager(capacity=10, refill_rate=10.0, max_inflight=1, clock=clock)

    with pytest.raises(RuntimeError, match="boom"):
        async with manager.acquire("t1"):
            assert manager.active_inflight("t1") == 1
            with pytest.raises(TenantConcurrencyLimitError):
                async with manager.acquire("t1"):
                    pass
            raise RuntimeError("boom")

    assert manager.active_inflight("t1") == 0


async def test_acquire_releases_slot_on_cancellation() -> None:
    clock = _FakeClock()
    manager = TenantBucketManager(capacity=10, refill_rate=10.0, max_inflight=1, clock=clock)
    entered = asyncio.Event()

    async def worker() -> None:
        async with manager.acquire("t1"):
            entered.set()
            await asyncio.sleep(10)

    task = asyncio.create_task(worker())
    await entered.wait()
    assert manager.active_inflight("t1") == 1

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert manager.active_inflight("t1") == 0
