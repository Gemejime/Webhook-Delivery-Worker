"""Redis Sorted Set (ZSET) delayed retry scheduler."""

import secrets
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Protocol

from api.schema.delivery_task import DeliveryTask
from internal.retry.backoff import compute_backoff_delay

_RNG = secrets.SystemRandom()


class AsyncRedisZSetClient(Protocol):
    """Minimal async Redis client protocol for ZSET retry scheduling."""

    def zadd(
        self,
        name: str,
        mapping: Mapping[Any, float],
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        incr: bool = False,
    ) -> Awaitable[Any]: ...

    def zcard(self, name: str) -> Awaitable[int]: ...


class ZSetRetryScheduler:
    """Enqueues retryable ``DeliveryTask`` items into ``webhook:retry:zset``.

    Tasks are stored as serialized JSON with score ``epoch_now + backoff_delay``,
    allowing the primary stream consumer to ``XACK`` immediately without PEL bloat.
    """

    def __init__(
        self,
        *,
        redis_client: AsyncRedisZSetClient,
        zset_key: str = "{webhook}:retry:zset",
        base_seconds: float = 1.0,
        max_seconds: float = 60.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._redis = redis_client
        self._zset_key = zset_key
        self._base_seconds = base_seconds
        self._max_seconds = max_seconds
        self._clock = clock

    async def schedule_retry(self, task: DeliveryTask) -> tuple[DeliveryTask, float, float]:
        """Increment ``attempt`` and enqueue ``task`` into the Redis retry ZSET.

        Returns ``(updated_task, backoff_delay, retry_at_epoch)``.
        Raises ``ValueError`` if ``task.attempt >= task.max_retries``.
        """
        if task.attempt >= task.max_retries:
            raise ValueError(
                f"Cannot schedule retry when attempt ({task.attempt}) >= "
                f"max_retries ({task.max_retries})"
            )

        next_attempt = task.attempt + 1
        updated_task = task.model_copy(update={"attempt": next_attempt})
        backoff_delay = compute_backoff_delay(
            next_attempt,
            base_seconds=self._base_seconds,
            max_seconds=self._max_seconds,
        )
        retry_at_epoch = self._clock() + backoff_delay

        serialized = updated_task.model_dump_json()
        await self._redis.zadd(self._zset_key, {serialized: retry_at_epoch})
        return updated_task, backoff_delay, retry_at_epoch

    async def reschedule_throttled(
        self,
        task: DeliveryTask,
        *,
        delay_seconds: float | None = None,
    ) -> tuple[DeliveryTask, float, float]:
        """Re-enqueue a bulkhead-throttled ``task`` without incrementing ``attempt``.

        Returns ``(task, applied_delay, retry_at_epoch)``.
        """
        if delay_seconds is not None:
            if delay_seconds < 0.0:
                raise ValueError(f"delay_seconds must be >= 0.0, got {delay_seconds}")
            applied_delay = delay_seconds
        else:
            applied_delay = float(_RNG.uniform(0.05, 0.5))

        retry_at_epoch = self._clock() + applied_delay
        serialized = task.model_dump_json()
        await self._redis.zadd(self._zset_key, {serialized: retry_at_epoch})
        return task, applied_delay, retry_at_epoch
