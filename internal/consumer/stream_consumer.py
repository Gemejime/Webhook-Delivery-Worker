"""Async Redis Streams consumer with bounded concurrent task dispatch."""

import asyncio
import json
import time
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

    async def xgroup_create(
        self,
        name: str,
        groupname: str,
        id: str = "$",  # noqa: A002
        mkstream: bool = False,
    ) -> Any: ...

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: dict[str, str],
        count: int | None = None,
        block: int | None = None,
    ) -> list[Any]: ...

    async def xack(self, name: str, groupname: str, *ids: str) -> int: ...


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
        stream_key: str = "webhook:delivery:stream",
        consumer_group: str = "rag-webhook-delivery-workers",
        consumer_name: str = "worker-1",
        read_count: int = 64,
        block_ms: int = 1000,
        max_concurrent_dispatches: int = 2500,
    ) -> None:
        self._redis = redis_client
        self._handler = handler
        self._stream_key = stream_key
        self._consumer_group = consumer_group
        self._consumer_name = consumer_name
        self._read_count = read_count
        self._block_ms = block_ms
        self._concurrency_sem = asyncio.Semaphore(max_concurrent_dispatches)
        self._inflight_tasks: set[asyncio.Task[None]] = set()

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

    async def _process_message(self, message_id: str, raw_fields: dict[Any, Any]) -> None:
        start = time.monotonic()
        try:
            task = parse_stream_message(raw_fields)
        except (ValidationError, json.JSONDecodeError, TypeError, ValueError) as exc:
            logger.warning(
                "stream_message_invalid",
                message_id=message_id,
                error_type=type(exc).__name__,
            )
            await self._ack(message_id)
            return

        async with self._concurrency_sem:
            try:
                result = await self._handler.handle(task)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                duration_ms = round((time.monotonic() - start) * 1000.0, 2)
                logger.error(
                    "stream_dispatch_unhandled_error",
                    delivery_id=task.delivery_id,
                    tenant_id=task.tenant_id,
                    trace_id=task.trace_id,
                    attempt=task.attempt,
                    duration_ms=duration_ms,
                    error_type=type(exc).__name__,
                )
                return

            await self._ack(message_id)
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
        task = asyncio.create_task(self._process_message(message_id, raw_fields))
        self._inflight_tasks.add(task)
        task.add_done_callback(self._inflight_tasks.discard)
        return task

    async def run_once(self) -> list[asyncio.Task[None]]:
        """Read one batch from Redis Streams and spawn concurrent dispatch tasks."""
        response = await self._redis.xreadgroup(
            groupname=self._consumer_group,
            consumername=self._consumer_name,
            streams={self._stream_key: ">"},
            count=self._read_count,
            block=self._block_ms,
        )

        spawned: list[asyncio.Task[None]] = []
        if not response:
            return spawned

        for _stream_name, entries in response:
            for raw_id, raw_fields in entries:
                message_id = raw_id.decode("utf-8") if isinstance(raw_id, bytes) else str(raw_id)
                spawned.append(self._spawn_message_task(message_id, raw_fields))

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
