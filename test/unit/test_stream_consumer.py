"""Unit tests for Redis Streams consumer with mocked async Redis client."""

import asyncio
import json
from typing import Any

from redis.exceptions import ResponseError

from api.schema.delivery_result import DeliveryResult
from api.schema.delivery_task import DeliveryTask
from internal.consumer.stream_consumer import StreamConsumer, parse_stream_message


class _FakeRedisClient:
    def __init__(self, batches: list[list[Any]]) -> None:
        self._batches = list(batches)
        self.groups_created: list[tuple[str, str, str, bool]] = []
        self.acked: list[tuple[str, str, tuple[str, ...]]] = []
        self.raise_busygroup = False

    async def xgroup_create(
        self,
        name: str,
        groupname: str,
        id: str = "$",  # noqa: A002
        mkstream: bool = False,
    ) -> bool:
        if self.raise_busygroup:
            raise ResponseError("BUSYGROUP Consumer Group name already exists")
        self.groups_created.append((name, groupname, id, mkstream))
        return True

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: dict[str, str],
        count: int | None = None,
        block: int | None = None,
    ) -> list[Any]:
        if self._batches:
            return self._batches.pop(0)
        return []

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        self.acked.append((name, groupname, ids))
        return len(ids)


class _RecordingHandler:
    def __init__(self, delay: float = 0.0) -> None:
        self.handled: list[DeliveryTask] = []
        self._delay = delay

    async def handle(self, task: DeliveryTask) -> DeliveryResult:
        if self._delay > 0:
            await asyncio.sleep(self._delay)
        self.handled.append(task)
        return DeliveryResult(
            delivery_id=task.delivery_id,
            tenant_id=task.tenant_id,
            event_type=task.event_type,
            status="success",
            http_status=200,
            attempt=task.attempt,
            timestamp_epoch=1735689600.0,
            trace_id=task.trace_id,
        )


def _sample_task_dict(delivery_id: str = "del-1", tenant_id: str = "t-1") -> dict[str, Any]:
    return {
        "delivery_id": delivery_id,
        "tenant_id": tenant_id,
        "target_url": "https://webhooks.example.com/event",
        "event_type": "rag.query.completed",
        "payload": {"ok": True},
        "signing_secret_ref": "ref-1",
        "attempt": 0,
        "max_retries": 5,
        "trace_id": "trace-1",
    }


def test_parse_stream_message_json_envelope_and_bytes() -> None:
    raw = {b"task": json.dumps(_sample_task_dict()).encode("utf-8")}
    task = parse_stream_message(raw)
    assert task.delivery_id == "del-1"
    assert task.payload == {"ok": True}


async def test_ensure_consumer_group_ignores_busygroup() -> None:
    redis = _FakeRedisClient([])
    redis.raise_busygroup = True
    consumer = StreamConsumer(redis_client=redis, handler=_RecordingHandler())
    await consumer.ensure_consumer_group()


async def test_stream_consumer_dispatches_and_acks_immediately() -> None:
    batch = [
        (
            b"webhook:delivery:stream",
            [
                (b"1-0", {b"task": json.dumps(_sample_task_dict("del-1", "t-1")).encode("utf-8")}),
                (b"2-0", {b"task": json.dumps(_sample_task_dict("del-2", "t-2")).encode("utf-8")}),
            ],
        )
    ]
    redis = _FakeRedisClient([batch])
    handler = _RecordingHandler()
    consumer = StreamConsumer(redis_client=redis, handler=handler)

    tasks = await consumer.run_once()
    assert len(tasks) == 2
    await consumer.drain()

    assert {t.delivery_id for t in handler.handled} == {"del-1", "del-2"}
    acked_ids = {msg_id for _, _, ids in redis.acked for msg_id in ids}
    assert acked_ids == {"1-0", "2-0"}


async def test_stream_consumer_acks_invalid_poison_pill_message() -> None:
    batch = [
        (
            b"webhook:delivery:stream",
            [(b"9-0", {b"task": b"{not-valid-json"})],
        )
    ]
    redis = _FakeRedisClient([batch])
    handler = _RecordingHandler()
    consumer = StreamConsumer(redis_client=redis, handler=handler)

    await consumer.run_once()
    await consumer.drain()

    assert handler.handled == []
    assert redis.acked == [("{webhook}:delivery:stream", "rag-webhook-delivery-workers", ("9-0",))]


async def test_stream_consumer_bounds_admitted_messages() -> None:
    gate = asyncio.Event()
    started = 0

    class _GatedHandler:
        async def handle(self, task: DeliveryTask) -> DeliveryResult:
            nonlocal started
            started += 1
            await gate.wait()
            return DeliveryResult(
                delivery_id=task.delivery_id,
                tenant_id=task.tenant_id,
                event_type=task.event_type,
                status="success",
                http_status=200,
                attempt=task.attempt,
                timestamp_epoch=1735689600.0,
                trace_id=task.trace_id,
            )

    class _CountingRedis(_FakeRedisClient):
        def __init__(self, batches: list[list[Any]]) -> None:
            super().__init__(batches)
            self.counts_requested: list[int | None] = []

        async def xreadgroup(
            self,
            groupname: str,
            consumername: str,
            streams: dict[str, str],
            count: int | None = None,
            block: int | None = None,
        ) -> list[Any]:
            self.counts_requested.append(count)
            return await super().xreadgroup(
                groupname, consumername, streams, count=count, block=block
            )

    batch1 = [
        (
            b"webhook:delivery:stream",
            [
                (b"1-0", {b"task": json.dumps(_sample_task_dict("del-1")).encode("utf-8")}),
                (b"2-0", {b"task": json.dumps(_sample_task_dict("del-2")).encode("utf-8")}),
            ],
        )
    ]
    batch2 = [
        (
            b"webhook:delivery:stream",
            [(b"3-0", {b"task": json.dumps(_sample_task_dict("del-3")).encode("utf-8")})],
        )
    ]
    redis = _CountingRedis([batch1, batch2])
    consumer = StreamConsumer(
        redis_client=redis,
        handler=_GatedHandler(),
        read_count=10,
        max_concurrent_dispatches=2,
    )

    tasks1 = await consumer.run_once()
    assert len(tasks1) == 2
    assert redis.counts_requested[0] == 2
    await asyncio.sleep(0)
    assert started == 2

    second_run = asyncio.create_task(consumer.run_once())
    await asyncio.sleep(0)
    assert not second_run.done()

    gate.set()
    await consumer.drain()
    tasks2 = await second_run
    assert len(tasks2) == 1
    await consumer.drain()


async def test_stream_consumer_recovers_handler_and_ack_failures_bounded() -> None:
    entry = (b"10-0", {b"task": json.dumps(_sample_task_dict("del-10")).encode("utf-8")})

    class _PendingRedis:
        def __init__(self) -> None:
            self.pending: list[tuple[bytes, dict[bytes, bytes]]] = [entry]
            self.streams_read: list[dict[str, str]] = []
            self.ack_attempts = 0
            self.fail_first_ack = True

        async def xgroup_create(
            self,
            name: str,
            groupname: str,
            id: str = "$",  # noqa: A002
            mkstream: bool = False,
        ) -> bool:
            return True

        async def xreadgroup(
            self,
            groupname: str,
            consumername: str,
            streams: dict[str, str],
            count: int | None = None,
            block: int | None = None,
        ) -> list[Any]:
            self.streams_read.append(dict(streams))
            if self.pending:
                return [(b"webhook:delivery:stream", list(self.pending))]
            return []

        async def xack(self, name: str, groupname: str, *ids: str) -> int:
            self.ack_attempts += 1
            if self.fail_first_ack:
                self.fail_first_ack = False
                raise RuntimeError("transient redis ack error")
            self.pending.clear()
            return len(ids)

    class _FlakyHandler:
        def __init__(self) -> None:
            self.calls = 0

        async def handle(self, task: DeliveryTask) -> DeliveryResult | None:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("transient handler error")
            return None

    redis = _PendingRedis()
    handler = _FlakyHandler()
    consumer = StreamConsumer(redis_client=redis, handler=handler, max_pending_recoveries=3)

    # 1st attempt: handler raises -> stays pending, not acked
    await consumer.run_once()
    await consumer.drain()
    assert handler.calls == 1
    assert redis.ack_attempts == 0

    # 2nd attempt (pending "0"): handler succeeds, ack raises -> stays pending, idempotent
    await consumer.run_once()
    await consumer.drain()
    assert handler.calls == 2
    assert redis.ack_attempts == 1

    # 3rd attempt (pending "0"): ack retried WITHOUT re-running handler.handle()
    await consumer.run_once()
    await consumer.drain()
    assert handler.calls == 2
    assert redis.ack_attempts == 2
    assert redis.pending == []


async def test_stream_consumer_retains_completion_marker_when_four_acks_fail() -> None:
    entry = (b"20-0", {b"task": json.dumps(_sample_task_dict("del-20")).encode("utf-8")})

    class _FourFailAckRedis:
        def __init__(self) -> None:
            self.pending: list[tuple[bytes, dict[bytes, bytes]]] = [entry]
            self.ack_attempts = 0

        async def xgroup_create(
            self,
            name: str,
            groupname: str,
            id: str = "$",  # noqa: A002
            mkstream: bool = False,
        ) -> bool:
            return True

        async def xreadgroup(
            self,
            groupname: str,
            consumername: str,
            streams: dict[str, str],
            count: int | None = None,
            block: int | None = None,
        ) -> list[Any]:
            if streams.get("{webhook}:delivery:stream") == "0" and self.pending:
                return [(b"{webhook}:delivery:stream", list(self.pending))]
            return []

        async def xack(self, name: str, groupname: str, *ids: str) -> int:
            self.ack_attempts += 1
            if self.ack_attempts <= 4:
                raise RuntimeError("transient redis ack error")
            self.pending.clear()
            return len(ids)

    redis = _FourFailAckRedis()
    handler = _RecordingHandler()
    consumer = StreamConsumer(
        redis_client=redis,
        handler=handler,
        max_pending_recoveries=3,
        ack_exhausted_backoff_seconds=0.0,
    )

    for _ in range(5):
        await consumer.run_once()
        await consumer.drain()

    assert len(handler.handled) == 1
    assert redis.ack_attempts == 5
    assert redis.pending == []


async def test_stream_consumer_advances_pending_cursor_past_inflight_entries() -> None:
    entry = (b"30-0", {b"task": json.dumps(_sample_task_dict("del-30")).encode("utf-8")})
    gate = asyncio.Event()

    class _SlowHandler:
        async def handle(self, task: DeliveryTask) -> DeliveryResult | None:
            await gate.wait()
            return None

    class _CursorRedis:
        def __init__(self) -> None:
            self.cursors: list[str] = []

        async def xgroup_create(
            self,
            name: str,
            groupname: str,
            id: str = "$",  # noqa: A002
            mkstream: bool = False,
        ) -> bool:
            return True

        async def xreadgroup(
            self,
            groupname: str,
            consumername: str,
            streams: dict[str, str],
            count: int | None = None,
            block: int | None = None,
        ) -> list[Any]:
            cursor = streams["{webhook}:delivery:stream"]
            self.cursors.append(cursor)
            if cursor == "0":
                return [(b"{webhook}:delivery:stream", [entry])]
            return []

        async def xack(self, name: str, groupname: str, *ids: str) -> int:
            return len(ids)

    redis = _CursorRedis()
    consumer = StreamConsumer(
        redis_client=redis,
        handler=_SlowHandler(),
        max_concurrent_dispatches=2,
        block_ms=50,
    )

    tasks = await consumer.run_once()
    assert len(tasks) == 1
    await asyncio.sleep(0)

    # Next pass uses cursor "30-0" (past active entry), sees empty, and falls through to ">"
    tasks2 = await consumer.run_once()
    assert tasks2 == []
    assert redis.cursors == ["0", "30-0", ">"]

    gate.set()
    await consumer.drain()


async def test_stream_consumer_autoclaims_stale_pending_and_preserves_recovery_generation() -> None:
    stale_entry = (b"40-0", {b"task": json.dumps(_sample_task_dict("del-stale")).encode("utf-8")})
    live_gate = asyncio.Event()
    fail_first_ack = True

    class _AutoclaimRedis:
        def __init__(self) -> None:
            self.autoclaim_calls: list[tuple[str, str, str, int, str, int | None]] = []
            self.xack_calls: list[str] = []
            self.pending_read_started = asyncio.Event()
            self.allow_pending_read_finish = asyncio.Event()

        async def xgroup_create(
            self,
            name: str,
            groupname: str,
            id: str = "$",  # noqa: A002
            mkstream: bool = False,
        ) -> bool:
            return True

        async def xreadgroup(
            self,
            groupname: str,
            consumername: str,
            streams: dict[str, str],
            count: int | None = None,
            block: int | None = None,
        ) -> list[Any]:
            cursor = streams["{webhook}:delivery:stream"]
            if cursor == "0":
                if not self.pending_read_started.is_set():
                    self.pending_read_started.set()
                    await self.allow_pending_read_finish.wait()
                return []
            return []

        async def xautoclaim(
            self,
            name: str,
            groupname: str,
            consumername: str,
            min_idle_time: int,
            start_id: str = "0-0",
            count: int | None = None,
        ) -> tuple[bytes, list[Any], list[Any]]:
            self.autoclaim_calls.append(
                (name, groupname, consumername, min_idle_time, start_id, count)
            )
            if start_id == "0-0" and len(self.autoclaim_calls) == 1:
                return (b"0-0", [stale_entry], [])
            return (b"0-0", [], [])

        async def xack(self, name: str, groupname: str, *ids: str) -> int:
            nonlocal fail_first_ack
            if fail_first_ack:
                fail_first_ack = False
                raise RuntimeError("transient ack error")
            self.xack_calls.extend(ids)
            return len(ids)

    handler = _RecordingHandler()
    redis = _AutoclaimRedis()
    consumer = StreamConsumer(
        redis_client=redis,
        handler=handler,
        pending_idle_ms=45_000,
        max_concurrent_dispatches=2,
        block_ms=50,
    )

    # First run_once claims stale entry via xautoclaim with idle threshold 45_000
    redis.allow_pending_read_finish.set()
    tasks = await consumer.run_once()
    assert len(tasks) == 1
    await asyncio.gather(*tasks)
    assert len(handler.handled) == 1
    assert handler.handled[0].delivery_id == "del-stale"
    assert redis.autoclaim_calls[0][3] == 45_000
    # First xack failed, so _recover_pending is True and _recovery_generation incremented
    assert consumer._recover_pending is True

    # Simulate generation increment during an in-flight empty pending read
    redis.pending_read_started.clear()
    redis.allow_pending_read_finish.clear()
    run_task = asyncio.create_task(consumer.run_once())
    await redis.pending_read_started.wait()
    consumer._recovery_generation += 1
    redis.allow_pending_read_finish.set()
    await run_task
    assert consumer._recover_pending is True
    assert consumer._pending_cursor == "0"
    live_gate.set()


async def test_stream_consumer_autoclaim_preserves_cursor_on_empty_batch_and_reschedules() -> None:
    stale_entry = (b"50-0", {b"task": json.dumps(_sample_task_dict("del-50")).encode("utf-8")})

    class _PagedAutoclaimRedis:
        def __init__(self) -> None:
            self.start_ids: list[str] = []
            self.call_count = 0

        async def xgroup_create(
            self,
            name: str,
            groupname: str,
            id: str = "$",  # noqa: A002
            mkstream: bool = False,
        ) -> bool:
            return True

        async def xreadgroup(
            self,
            groupname: str,
            consumername: str,
            streams: dict[str, str],
            count: int | None = None,
            block: int | None = None,
        ) -> list[Any]:
            return []

        async def xautoclaim(
            self,
            name: str,
            groupname: str,
            consumername: str,
            min_idle_time: int,
            start_id: str = "0-0",
            count: int | None = None,
        ) -> tuple[bytes, list[Any], list[Any]]:
            self.call_count += 1
            self.start_ids.append(start_id)
            if self.call_count == 1:
                # Empty batch but non-zero next_cursor: must preserve next_cursor
                return (b"45-0", [], [])
            if self.call_count == 2:
                return (b"0-0", [stale_entry], [])
            return (b"0-0", [], [])

        async def xack(self, name: str, groupname: str, *ids: str) -> int:
            return len(ids)

    handler = _RecordingHandler()
    redis = _PagedAutoclaimRedis()
    consumer = StreamConsumer(
        redis_client=redis,
        handler=handler,
        pending_idle_ms=10,
        autoclaim_interval_seconds=0.05,
        max_concurrent_dispatches=2,
        block_ms=10,
    )

    # First pass gets empty batch with cursor 45-0, continues to > without resetting cursor
    tasks1 = await consumer.run_once()
    assert tasks1 == []
    assert consumer._autoclaim_cursor == "45-0"

    # Second pass resumes at 45-0, claims stale_entry, and finishes scan ("0-0")
    tasks2 = await consumer.run_once()
    assert len(tasks2) == 1
    await asyncio.gather(*tasks2)
    assert redis.start_ids == ["0-0", "45-0"]
    assert consumer._autoclaim_cursor == "0-0"

    # Immediate third pass skips xautoclaim until interval elapses
    tasks3 = await consumer.run_once()
    assert tasks3 == []
    assert redis.call_count == 2

    # After interval elapses, periodic xautoclaim runs again
    await asyncio.sleep(0.06)
    await consumer.run_once()
    assert redis.call_count == 3
