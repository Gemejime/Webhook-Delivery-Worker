"""Publishers for ``webhook:delivery:dlq`` and ``webhook:audit:stream``."""

from collections.abc import Awaitable
from typing import Any, Protocol

from api.schema.delivery_result import DeliveryResult
from api.schema.delivery_task import DeliveryTask


class AsyncRedisPublishClient(Protocol):
    """Minimal async Redis client protocol for publishing DLQ and audit records."""

    def xadd(
        self,
        name: str,
        fields: dict[Any, Any],
        id: str = "*",  # noqa: A002
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> Awaitable[Any]: ...


class DLQPublisher:
    """Publishes sanitized DLQ records and audit receipts to Redis Streams.

    Never writes raw webhook payloads, signing secrets, or auth headers to
    ``webhook:delivery:dlq`` or ``webhook:audit:stream``.
    """

    def __init__(
        self,
        *,
        redis_client: AsyncRedisPublishClient,
        dlq_stream_key: str = "webhook:delivery:dlq",
        audit_stream_key: str = "webhook:audit:stream",
    ) -> None:
        self._redis = redis_client
        self._dlq_stream_key = dlq_stream_key
        self._audit_stream_key = audit_stream_key
        self._accepted_dlq_ids: dict[str, str] = {}

    async def publish_audit(self, result: DeliveryResult) -> str:
        """Emit a ``DeliveryResult`` audit receipt to ``webhook:audit:stream``."""
        entry_id = await self._redis.xadd(
            self._audit_stream_key,
            {"result": result.model_dump_json()},
        )
        return entry_id.decode("utf-8") if isinstance(entry_id, bytes) else str(entry_id)

    async def publish_dlq(
        self,
        result: DeliveryResult,
        task: DeliveryTask,
        *,
        idempotency_key: str | None = None,
    ) -> tuple[str, str]:
        """Publish a terminal failure record to ``webhook:delivery:dlq`` and audit stream.

        Retains the accepted DLQ stream ID if ``publish_audit`` fails so retries
        reuse the existing DLQ record without appending a duplicate.

        Returns ``(dlq_entry_id, audit_entry_id)``.
        """
        key = idempotency_key or f"{result.delivery_id}:{result.attempt}"
        dlq_id_str = self._accepted_dlq_ids.get(key)
        if dlq_id_str is None:
            dlq_fields = {
                "result": result.model_dump_json(),
                "target_host": task.target_url.host or "",
                "max_retries": str(task.max_retries),
            }
            dlq_entry_id = await self._redis.xadd(self._dlq_stream_key, dlq_fields)
            dlq_id_str = (
                dlq_entry_id.decode("utf-8")
                if isinstance(dlq_entry_id, bytes)
                else str(dlq_entry_id)
            )
            self._accepted_dlq_ids[key] = dlq_id_str

        audit_id_str = await self.publish_audit(result)
        self._accepted_dlq_ids.pop(key, None)
        return dlq_id_str, audit_id_str
