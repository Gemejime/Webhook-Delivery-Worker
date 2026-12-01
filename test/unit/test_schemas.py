"""Unit tests for DeliveryTask and DeliveryResult Pydantic v2 schemas."""

import pytest
from pydantic import ValidationError

from api.schema.delivery_result import DeliveryResult
from api.schema.delivery_task import DeliveryTask


def _valid_task_data() -> dict[str, object]:
    return {
        "delivery_id": "del-01J9XYZ",
        "tenant_id": "tenant-acme",
        "target_url": "https://webhooks.example.com/hook",
        "event_type": "rag.index.completed",
        "payload": {"document_id": "doc-123", "status": "indexed"},
        "signing_secret_ref": "secret-ref-acme-v1",
        "attempt": 0,
        "max_retries": 5,
        "trace_id": "trace-abc-123",
    }


def test_delivery_task_valid() -> None:
    task = DeliveryTask.model_validate(_valid_task_data())
    assert task.delivery_id == "del-01J9XYZ"
    assert task.attempt == 0
    assert task.max_retries == 5


def test_delivery_task_forbids_extra_fields() -> None:
    data = _valid_task_data()
    data["unexpected_field"] = "nope"
    with pytest.raises(ValidationError):
        DeliveryTask.model_validate(data)


def test_delivery_task_attempt_exceeds_max_retries_rejected() -> None:
    data = _valid_task_data()
    data["attempt"] = 6
    data["max_retries"] = 5
    with pytest.raises(ValidationError, match="attempt"):
        DeliveryTask.model_validate(data)


def test_delivery_task_negative_attempt_rejected() -> None:
    data = _valid_task_data()
    data["attempt"] = -1
    with pytest.raises(ValidationError):
        DeliveryTask.model_validate(data)


def test_delivery_task_rejects_non_http_url() -> None:
    data = _valid_task_data()
    data["target_url"] = "ftp://webhooks.example.com/hook"
    with pytest.raises(ValidationError):
        DeliveryTask.model_validate(data)


def test_delivery_result_valid() -> None:
    result = DeliveryResult(
        delivery_id="del-01J9XYZ",
        tenant_id="tenant-acme",
        event_type="rag.index.completed",
        status="dlq_fatal",
        http_status=302,
        failure_reason="redirect_blocked_3xx",
        attempt=0,
        timestamp_epoch=1735689600.0,
        trace_id="trace-abc-123",
    )
    assert result.status == "dlq_fatal"
    assert result.http_status == 302


def test_delivery_result_forbids_extra_fields() -> None:
    with pytest.raises(ValidationError):
        DeliveryResult.model_validate(
            {
                "delivery_id": "del-01J9XYZ",
                "tenant_id": "tenant-acme",
                "event_type": "rag.index.completed",
                "status": "success",
                "attempt": 0,
                "timestamp_epoch": 1735689600.0,
                "trace_id": "trace-abc-123",
                "extra": "forbidden",
            }
        )
