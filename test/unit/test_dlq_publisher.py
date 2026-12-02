"""Unit tests for DLQ and audit stream publishers."""

from collections.abc import Mapping
from typing import Any

from api.schema.delivery_result import DeliveryResult
from api.schema.delivery_task import DeliveryTask
from internal.dlq.publisher import DLQPublisher


class FakeStreamPublishRedis:
    def __init__(self) -> None:
        self.entries: list[tuple[str, dict[str, str]]] = []

    async def xadd(
        self,
        name: str,
        fields: Mapping[Any, Any],
        id: str = "*",  # noqa: A002
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> bytes:
        str_fields = {str(k): str(v) for k, v in fields.items()}
        self.entries.append((name, str_fields))
        return f"1700000000000-{len(self.entries)}".encode()


def _sample_task() -> DeliveryTask:
    return DeliveryTask(
        delivery_id="deliv-dlq-1",
        tenant_id="tenant-1",
        target_url="https://hooks.example.com/webhook",
        event_type="document.indexed",
        payload={"pii_email": "alice@secret-corp.example", "token": "super-secret"},
        signing_secret_ref="whsec_ref",
        attempt=2,
        max_retries=5,
        trace_id="trace-dlq-1",
    )


async def test_publish_audit_writes_delivery_result_without_payload() -> None:
    redis = FakeStreamPublishRedis()
    publisher = DLQPublisher(redis_client=redis)
    result = DeliveryResult(
        delivery_id="deliv-dlq-1",
        tenant_id="tenant-1",
        event_type="document.indexed",
        status="success",
        http_status=200,
        failure_reason=None,
        attempt=0,
        timestamp_epoch=1700000000.0,
        trace_id="trace-dlq-1",
    )

    entry_id = await publisher.publish_audit(result)

    assert entry_id == "1700000000000-1"
    assert len(redis.entries) == 1
    stream_name, fields = redis.entries[0]
    assert stream_name == "webhook:audit:stream"
    parsed = DeliveryResult.model_validate_json(fields["result"])
    assert parsed == result


async def test_publish_dlq_writes_sanitized_dlq_and_audit_without_pii() -> None:
    redis = FakeStreamPublishRedis()
    publisher = DLQPublisher(redis_client=redis)
    task = _sample_task()
    result = DeliveryResult(
        delivery_id=task.delivery_id,
        tenant_id=task.tenant_id,
        event_type=task.event_type,
        status="dlq_fatal",
        http_status=302,
        failure_reason="redirect_blocked_3xx",
        attempt=task.attempt,
        timestamp_epoch=1700000005.0,
        trace_id=task.trace_id,
    )

    dlq_id, audit_id = await publisher.publish_dlq(result, task)

    assert dlq_id == "1700000000000-1"
    assert audit_id == "1700000000000-2"
    assert len(redis.entries) == 2

    dlq_stream, dlq_fields = redis.entries[0]
    assert dlq_stream == "webhook:delivery:dlq"
    assert dlq_fields["target_host"] == "hooks.example.com"
    assert dlq_fields["max_retries"] == "5"
    assert "alice@secret-corp.example" not in dlq_fields["result"]
    assert "super-secret" not in dlq_fields["result"]
    assert "whsec_ref" not in dlq_fields["result"]
    assert DeliveryResult.model_validate_json(dlq_fields["result"]) == result

    audit_stream, audit_fields = redis.entries[1]
    assert audit_stream == "webhook:audit:stream"
    assert DeliveryResult.model_validate_json(audit_fields["result"]) == result


async def test_publish_dlq_is_idempotent_when_audit_write_retries() -> None:
    import pytest

    class FlakyAuditRedis(FakeStreamPublishRedis):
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
                raise RuntimeError("transient audit stream failure")
            return await super().xadd(name, fields, id=id, maxlen=maxlen, approximate=approximate)

    redis = FlakyAuditRedis()
    publisher = DLQPublisher(redis_client=redis)
    task = _sample_task()
    result = DeliveryResult(
        delivery_id=task.delivery_id,
        tenant_id=task.tenant_id,
        event_type=task.event_type,
        status="dlq_fatal",
        http_status=302,
        failure_reason="redirect_blocked_3xx",
        attempt=task.attempt,
        timestamp_epoch=1700000005.0,
        trace_id=task.trace_id,
    )

    with pytest.raises(RuntimeError, match="transient audit stream failure"):
        await publisher.publish_dlq(result, task, idempotency_key="10-0")

    assert [s for s, _ in redis.entries] == ["webhook:delivery:dlq"]
    dlq_id, audit_id = await publisher.publish_dlq(result, task, idempotency_key="10-0")
    assert dlq_id == "1700000000000-1"
    assert audit_id == "1700000000000-2"
    assert [s for s, _ in redis.entries] == ["webhook:delivery:dlq", "webhook:audit:stream"]
