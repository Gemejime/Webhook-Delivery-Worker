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
    assert redis.acked == [("webhook:delivery:stream", "rag-webhook-delivery-workers", ("9-0",))]
