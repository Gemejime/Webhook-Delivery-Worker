"""Async Redis Streams consumer with bounded concurrent task dispatch."""

import asyncio
import inspect
import json
import time
from collections.abc import Awaitable
from typing import Any, Protocol

from pydantic import ValidationError
from redis.exceptions import ResponseError

from api.schema.delivery_result import DeliveryResult
from api.schema.delivery_task import DeliveryTask
from internal.telemetry.logging import get_logger

logger = get_logger(__name__)


class DeliveryHandler(Protocol):
    """Protocol for processing a validated ``DeliveryTask``."""

    async def handle(self, task: DeliveryTask) -> DeliveryResult | None: ...


class AsyncRedisStreamClient(Protocol):
    """Minimal async Redis client protocol for Streams ingestion."""

    def xgroup_create(
        self,
        name: str,
        groupname: str,
        id: str = "$",  # noqa: A002
        mkstream: bool = False,
    ) -> Awaitable[Any]: ...

    def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: dict[Any, Any],
        count: int | None = None,
        block: int | None = None,
    ) -> Awaitable[Any]: ...

    def xack(self, name: str, groupname: str, *ids: str) -> Awaitable[int]: ...


def _decode_fields(raw_fields: dict[Any, Any]) -> dict[str, Any]:
    decoded: dict[str, Any] = {}
    for key, value in raw_fields.items():
        k = key.decode("utf-8") if isinstance(key, bytes) else str(key)
        v: Any = value.decode("utf-8") if isinstance(value, bytes) else value
        decoded[k] = v
    return decoded


def parse_stream_message(raw_fields: dict[Any, Any]) -> DeliveryTask:
    """Parse a Redis Stream field mapping into a validated ``DeliveryTask``."""
    fields = _decode_fields(raw_fields)

    for envelope_key in ("task", "data"):
        if envelope_key in fields and isinstance(fields[envelope_key], str):
            loaded = json.loads(fields[envelope_key])
            if isinstance(loaded, dict):
                return DeliveryTask.model_validate(loaded)

    if "payload" in fields and isinstance(fields["payload"], str):
        fields["payload"] = json.loads(fields["payload"])

    return DeliveryTask.model_validate(fields)


class StreamConsumer:
    """Consumes ``DeliveryTask`` messages from Redis Streams and dispatches concurrently."""

    def __init__(
        self,
        *,
        redis_client: AsyncRedisStreamClient,
        handler: DeliveryHandler,
        stream_key: str = "{webhook}:delivery:stream",
        consumer_group: str = "rag-webhook-delivery-workers",
        consumer_name: str = "worker-1",
        read_count: int = 64,
        block_ms: int = 1000,
        max_concurrent_dispatches: int = 2500,
        max_pending_recoveries: int = 3,
        ack_exhausted_backoff_seconds: float = 0.05,
        pending_idle_ms: int = 60_000,
        autoclaim_interval_seconds: float | None = None,
    ) -> None:
        if read_count < 1:
            raise ValueError("read_count must be >= 1")
        if max_concurrent_dispatches < 1:
            raise ValueError("max_concurrent_dispatches must be >= 1")
        if max_pending_recoveries < 0:
            raise ValueError("max_pending_recoveries must be >= 0")
        if pending_idle_ms < 0:
            raise ValueError("pending_idle_ms must be >= 0")
        if autoclaim_interval_seconds is not None and autoclaim_interval_seconds < 0:
            raise ValueError("autoclaim_interval_seconds must be >= 0")

        self._redis = redis_client
        self._handler = handler
        sig = inspect.signature(handler.handle)
        self._handler_accepts_entry_id = "entry_id" in sig.parameters or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        )
        self._stream_key = stream_key
        self._consumer_group = consumer_group
        self._consumer_name = consumer_name
        self._read_count = read_count
        self._block_ms = block_ms
        self._max_concurrent_dispatches = max_concurrent_dispatches
        self._max_pending_recoveries = max_pending_recoveries
        self._ack_exhausted_backoff_seconds = ack_exhausted_backoff_seconds
        self._pending_idle_ms = pending_idle_ms
        self._autoclaim_interval_seconds = (
            autoclaim_interval_seconds
            if autoclaim_interval_seconds is not None
            else (max(pending_idle_ms / 1000.0, 1.0) if pending_idle_ms > 0 else 0.0)
        )
        self._concurrency_sem = asyncio.Semaphore(max_concurrent_dispatches)
        self._inflight_tasks: set[asyncio.Task[None]] = set()
        self._inflight_ids: set[str] = set()
        self._completed_unacked: set[str] = set()
        self._recovery_attempts: dict[str, int] = {}
        self._recover_pending = True
        self._pending_cursor: str = "0"
        self._autoclaim_cursor: str = "0-0"
        self._next_autoclaim_at: float = 0.0
        self._recovery_generation: int = 0

    async def ensure_consumer_group(self) -> None:
        """Create the Redis Stream consumer group if it does not already exist."""
        try:
            await self._redis.xgroup_create(
                name=self._stream_key,
                groupname=self._consumer_group,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def _ack(self, message_id: str) -> None:
        await self._redis.xack(self._stream_key, self._consumer_group, message_id)
        self._completed_unacked.discard(message_id)
        self._recovery_attempts.pop(message_id, None)

    async def _ack_with_recovery(self, message_id: str, *, delivery_id: str | None = None) -> bool:
        try:
            await self._ack(message_id)
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            attempts = self._recovery_attempts.get(message_id, 0) + 1
            self._recovery_attempts[message_id] = attempts
            self._completed_unacked.add(message_id)
            self._recover_pending = True
            self._pending_cursor = "0"
            self._recovery_generation += 1
            logger.error(
                "stream_ack_failed",
                message_id=message_id,
                delivery_id=delivery_id,
                recovery_attempt=attempts,
                error_type=type(exc).__name__,
            )
            if attempts > self._max_pending_recoveries:
                logger.error(
                    "stream_pending_recovery_exhausted",
                    message_id=message_id,
                    delivery_id=delivery_id,
                    recovery_attempts=attempts,
                )
                if self._ack_exhausted_backoff_seconds > 0.0:
                    delay = min(
                        self._ack_exhausted_backoff_seconds
                        * (2 ** min(attempts - self._max_pending_recoveries - 1, 5)),
                        5.0,
                    )
                    await asyncio.sleep(delay)
            return False

    async def _process_message(self, message_id: str, raw_fields: dict[Any, Any]) -> None:
        start = time.monotonic()
        if message_id in self._completed_unacked:
            await self._ack_with_recovery(message_id)
            return

        try:
            task = parse_stream_message(raw_fields)
        except (ValidationError, json.JSONDecodeError, TypeError, ValueError) as exc:
            logger.warning(
                "stream_message_invalid",
                message_id=message_id,
                error_type=type(exc).__name__,
            )
            await self._ack_with_recovery(message_id)
            return

        try:
            if self._handler_accepts_entry_id:
                result = await self._handler.handle(task, entry_id=message_id)  # type: ignore[call-arg]
            else:
                result = await self._handler.handle(task)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            duration_ms = round((time.monotonic() - start) * 1000.0, 2)
            attempts = self._recovery_attempts.get(message_id, 0) + 1
            self._recovery_attempts[message_id] = attempts
            self._recover_pending = True
            self._pending_cursor = "0"
            self._recovery_generation += 1
            logger.error(
                "stream_dispatch_unhandled_error",
                message_id=message_id,
                delivery_id=task.delivery_id,
                tenant_id=task.tenant_id,
                trace_id=task.trace_id,
                attempt=task.attempt,
                recovery_attempt=attempts,
                duration_ms=duration_ms,
                error_type=type(exc).__name__,
            )
            if attempts > self._max_pending_recoveries:
                logger.error(
                    "stream_pending_recovery_exhausted",
                    message_id=message_id,
                    delivery_id=task.delivery_id,
                    recovery_attempts=attempts,
                )
                if self._ack_exhausted_backoff_seconds > 0.0:
                    delay = min(
                        self._ack_exhausted_backoff_seconds
                        * (2 ** min(attempts - self._max_pending_recoveries - 1, 5)),
                        5.0,
                    )
                    await asyncio.sleep(delay)
            return

        acked = await self._ack_with_recovery(message_id, delivery_id=task.delivery_id)
        if not acked:
            return

        duration_ms = round((time.monotonic() - start) * 1000.0, 2)
        logger.info(
            "stream_message_processed",
            delivery_id=task.delivery_id,
            tenant_id=task.tenant_id,
            trace_id=task.trace_id,
            attempt=task.attempt,
            status=result.status if result is not None else "completed",
            status_code=result.http_status if result is not None else None,
            duration_ms=duration_ms,
        )

    def _spawn_message_task(
        self,
        message_id: str,
        raw_fields: dict[Any, Any],
    ) -> asyncio.Task[None]:
        self._inflight_ids.add(message_id)
        task = asyncio.create_task(self._process_message(message_id, raw_fields))
        self._inflight_tasks.add(task)

        def _on_done(done_task: asyncio.Task[None]) -> None:
            self._inflight_tasks.discard(done_task)
            self._inflight_ids.discard(message_id)
            self._concurrency_sem.release()

        task.add_done_callback(_on_done)
        return task

    async def _reserve_dispatch_slots(self) -> int:
        await self._concurrency_sem.acquire()
        reserved = 1
        while reserved < self._read_count and not self._concurrency_sem.locked():
            await self._concurrency_sem.acquire()
            reserved += 1
        return reserved

    def _release_dispatch_slots(self, count: int) -> None:
        for _ in range(count):
            self._concurrency_sem.release()

    async def run_once(self) -> list[asyncio.Task[None]]:
        """Read one bounded batch from Redis Streams and spawn concurrent dispatch tasks."""
        reserved = await self._reserve_dispatch_slots()
        try:
            response: list[Any] = []
            if self._recover_pending:
                recovery_gen = self._recovery_generation
                response = await self._redis.xreadgroup(
                    groupname=self._consumer_group,
                    consumername=self._consumer_name,
                    streams={self._stream_key: self._pending_cursor},
                    count=reserved,
                )
                pending_entries = [
                    (
                        raw_id.decode("utf-8") if isinstance(raw_id, bytes) else str(raw_id),
                        raw_fields,
                    )
                    for _stream_name, entries in response
                    for raw_id, raw_fields in entries
                ]
                if not pending_entries:
                    self._pending_cursor = "0"
                    if self._recovery_generation == recovery_gen:
                        self._recover_pending = False
                    response = []
                else:
                    if self._recovery_generation == recovery_gen:
                        self._pending_cursor = pending_entries[-1][0]
                    if all(msg_id in self._inflight_ids for msg_id, _ in pending_entries):
                        response = []

            if not response:
                xautoclaim_fn = getattr(self._redis, "xautoclaim", None)
                now = time.monotonic()
                if callable(xautoclaim_fn) and (
                    self._autoclaim_cursor != "0-0" or now >= self._next_autoclaim_at
                ):
                    claim_result = await xautoclaim_fn(
                        self._stream_key,
                        self._consumer_group,
                        self._consumer_name,
                        min_idle_time=self._pending_idle_ms,
                        start_id=self._autoclaim_cursor,
                        count=reserved,
                    )
                    next_cursor_raw = claim_result[0]
                    claimed_entries = list(claim_result[1] or [])
                    next_cursor = (
                        next_cursor_raw.decode("utf-8")
                        if isinstance(next_cursor_raw, bytes)
                        else str(next_cursor_raw)
                    )
                    self._autoclaim_cursor = next_cursor
                    if next_cursor == "0-0":
                        self._next_autoclaim_at = now + self._autoclaim_interval_seconds
                    if claimed_entries:
                        response = [(self._stream_key, claimed_entries)]

            if not response:
                response = await self._redis.xreadgroup(
                    groupname=self._consumer_group,
                    consumername=self._consumer_name,
                    streams={self._stream_key: ">"},
                    count=reserved,
                    block=self._block_ms,
                )
        except BaseException:
            self._release_dispatch_slots(reserved)
            raise

        spawned: list[asyncio.Task[None]] = []
        if response:
            for _stream_name, entries in response:
                for raw_id, raw_fields in entries:
                    if len(spawned) >= reserved:
                        break
                    message_id = (
                        raw_id.decode("utf-8") if isinstance(raw_id, bytes) else str(raw_id)
                    )
                    if message_id in self._inflight_ids:
                        continue
                    spawned.append(self._spawn_message_task(message_id, raw_fields))

        unused = reserved - len(spawned)
        if unused > 0:
            self._release_dispatch_slots(unused)
        return spawned

    async def drain(self) -> None:
        """Await completion of all currently in-flight message tasks."""
        if self._inflight_tasks:
            await asyncio.gather(*list(self._inflight_tasks), return_exceptions=True)

    async def run(self, stop_event: asyncio.Event) -> None:
        """Continuously consume from Redis Streams until ``stop_event`` is set."""
        await self.ensure_consumer_group()
        while not stop_event.is_set():
            await self.run_once()
        await self.drain()
