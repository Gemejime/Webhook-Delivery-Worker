"""Main worker process: uvloop lifecycle, FastAPI probes, and Stream consumer."""

import asyncio
import contextlib
import signal
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import uvicorn
from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse

from api.schema.delivery_result import DeliveryResult
from api.schema.delivery_task import DeliveryTask
from internal.config.settings import Settings, get_settings
from internal.consumer.stream_consumer import StreamConsumer
from internal.consumer.tenant_bucket import TenantBucketManager, TenantBulkheadError
from internal.dlq.publisher import DLQPublisher
from internal.queue.redis_client import create_redis_client
from internal.retry.classifier import (
    ClassificationResult,
    classify_exception,
    classify_status_code,
)
from internal.retry.zset_scheduler import ZSetRetryScheduler
from internal.security.dns_resolver import SafeDNSResolver
from internal.security.ip_filter import SSRFBlockedError
from internal.security.signer import (
    FileSecretResolver,
    InMemorySecretResolver,
    SecretResolver,
    WebhookSigner,
)
from internal.telemetry.logging import configure_logging, get_logger
from internal.telemetry.metrics import (
    WEBHOOK_ACTIVE_CONNECTIONS,
    WEBHOOK_DELAYED_QUEUE_DEPTH,
    WEBHOOK_DELIVERY_ATTEMPTS_TOTAL,
    WEBHOOK_RESPONSE_BOMBS_INTERCEPTED_TOTAL,
    WEBHOOK_SSRF_REJECTIONS_TOTAL,
    render_prometheus_metrics,
)
from internal.telemetry.tracer import configure_tracing, get_tracer
from internal.transport.client_pool import WebhookClientPool
from internal.transport.response_guard import ResponseBombError

logger = get_logger(__name__)
_tracer = get_tracer(__name__)

_DEFAULT_OPENAPI_PATH = Path(__file__).resolve().parents[2] / "api" / "openapi" / "openapi.yaml"


class AsyncRedisOperationalClient(Protocol):
    """Minimal protocol for readiness Redis ping and metrics ZCARD."""

    def ping(self) -> Awaitable[Any]: ...

    def zcard(self, name: str) -> Awaitable[int]: ...


@dataclass(slots=True)
class WorkerState:
    """Mutable operational probe state for ``/ready`` and ``/metrics``."""

    redis_client: AsyncRedisOperationalClient
    retry_zset_key: str = "{webhook}:retry:zset"
    draining: bool = False


@dataclass(slots=True)
class _PendingOutcome:
    """In-memory outbox entry separating HTTP dispatch from retry/DLQ/audit recovery."""

    result: DeliveryResult
    route: str
    retry_scheduled: bool = False
    backoff_delay: float = 0.0


class WebhookDeliveryHandler:
    """Orchestrates bulkhead, signing, pinned dispatch, and retry/DLQ routing."""

    def __init__(
        self,
        *,
        tenant_bucket: TenantBucketManager,
        signer: WebhookSigner,
        client_pool: WebhookClientPool,
        retry_scheduler: ZSetRetryScheduler,
        dlq_publisher: DLQPublisher,
        max_retries: int | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._tenant_bucket = tenant_bucket
        self._signer = signer
        self._client_pool = client_pool
        self._retry_scheduler = retry_scheduler
        self._dlq_publisher = dlq_publisher
        self._max_retries = max_retries
        self._clock = clock
        self._pending_outbox: dict[str, _PendingOutcome] = {}

    async def _execute_attempt(self, task: DeliveryTask) -> ClassificationResult:
        try:
            async with self._tenant_bucket.acquire(task.tenant_id):
                WEBHOOK_ACTIVE_CONNECTIONS.inc()
                try:
                    body_bytes, headers = await self._signer.sign(
                        delivery_id=task.delivery_id,
                        signing_secret_ref=task.signing_secret_ref,
                        payload=task.payload,
                    )
                    response = await self._client_pool.post_webhook(
                        str(task.target_url),
                        content=body_bytes,
                        headers=headers,
                    )
                    return classify_status_code(response.status_code)
                finally:
                    WEBHOOK_ACTIVE_CONNECTIONS.dec()
        except asyncio.CancelledError:
            raise
        except TenantBulkheadError:
            raise
        except SSRFBlockedError as exc:
            WEBHOOK_SSRF_REJECTIONS_TOTAL.labels(reason=exc.reason).inc()
            return classify_exception(exc)
        except ResponseBombError as exc:
            WEBHOOK_RESPONSE_BOMBS_INTERCEPTED_TOTAL.inc()
            return classify_exception(exc)
        except Exception as exc:
            return classify_exception(exc)

    async def handle(self, task: DeliveryTask, *, entry_id: str | None = None) -> DeliveryResult:
        """Execute a single ``DeliveryTask`` and route to audit, ZSET retry, or DLQ."""
        with _tracer.start_as_current_span("webhook.deliver") as span:
            span.set_attribute("delivery_id", task.delivery_id)
            span.set_attribute("tenant_id", task.tenant_id)
            span.set_attribute("attempt", task.attempt)
            span.set_attribute("event_type", task.event_type)

            attempt_start = time.monotonic()
            pending = self._pending_outbox.get(entry_id) if entry_id is not None else None

            if pending is None:
                try:
                    outcome = await self._execute_attempt(task)
                except TenantBulkheadError as exc:
                    now_epoch = self._clock()
                    WEBHOOK_DELIVERY_ATTEMPTS_TOTAL.labels(status="retry_scheduled").inc()
                    pending = _PendingOutcome(
                        result=DeliveryResult(
                            delivery_id=task.delivery_id,
                            tenant_id=task.tenant_id,
                            event_type=task.event_type,
                            status="retry_scheduled",
                            http_status=None,
                            failure_reason=exc.reason,
                            attempt=task.attempt,
                            timestamp_epoch=now_epoch,
                            trace_id=task.trace_id,
                        ),
                        route="throttled",
                    )
                else:
                    now_epoch = self._clock()
                    effective_max_retries = (
                        min(task.max_retries, self._max_retries)
                        if self._max_retries is not None
                        else task.max_retries
                    )
                    if outcome.status == "success":
                        WEBHOOK_DELIVERY_ATTEMPTS_TOTAL.labels(status="success").inc()
                        pending = _PendingOutcome(
                            result=DeliveryResult(
                                delivery_id=task.delivery_id,
                                tenant_id=task.tenant_id,
                                event_type=task.event_type,
                                status="success",
                                http_status=outcome.http_status,
                                failure_reason=None,
                                attempt=task.attempt,
                                timestamp_epoch=now_epoch,
                                trace_id=task.trace_id,
                            ),
                            route="success",
                        )
                    elif (
                        outcome.status == "retry_scheduled" and task.attempt < effective_max_retries
                    ):
                        WEBHOOK_DELIVERY_ATTEMPTS_TOTAL.labels(status="retry_scheduled").inc()
                        pending = _PendingOutcome(
                            result=DeliveryResult(
                                delivery_id=task.delivery_id,
                                tenant_id=task.tenant_id,
                                event_type=task.event_type,
                                status="retry_scheduled",
                                http_status=outcome.http_status,
                                failure_reason=outcome.failure_reason,
                                attempt=task.attempt,
                                timestamp_epoch=now_epoch,
                                trace_id=task.trace_id,
                            ),
                            route="retry_scheduled",
                        )
                    else:
                        failure_reason = (
                            "max_retries_exceeded"
                            if outcome.status == "retry_scheduled"
                            else outcome.failure_reason
                        )
                        WEBHOOK_DELIVERY_ATTEMPTS_TOTAL.labels(status="dlq_fatal").inc()
                        pending = _PendingOutcome(
                            result=DeliveryResult(
                                delivery_id=task.delivery_id,
                                tenant_id=task.tenant_id,
                                event_type=task.event_type,
                                status="dlq_fatal",
                                http_status=outcome.http_status,
                                failure_reason=failure_reason,
                                attempt=task.attempt,
                                timestamp_epoch=now_epoch,
                                trace_id=task.trace_id,
                            ),
                            route="dlq_fatal",
                        )

                if entry_id is not None:
                    self._pending_outbox[entry_id] = pending

            if pending.route == "throttled":
                if not pending.retry_scheduled:
                    _, delay_s, _ = await self._retry_scheduler.reschedule_throttled(task)
                    pending.backoff_delay = delay_s
                    pending.retry_scheduled = True
                await self._dlq_publisher.publish_audit(pending.result)
                logger.info(
                    "webhook_throttled_rescheduled",
                    delivery_id=task.delivery_id,
                    tenant_id=task.tenant_id,
                    trace_id=task.trace_id,
                    attempt=task.attempt,
                    failure_reason=pending.result.failure_reason,
                    backoff_delay_seconds=round(pending.backoff_delay, 3),
                )
                if entry_id is not None:
                    self._pending_outbox.pop(entry_id, None)
                return pending.result

            if pending.route == "success":
                await self._dlq_publisher.publish_audit(pending.result)
                if entry_id is not None:
                    self._pending_outbox.pop(entry_id, None)
                return pending.result

            if pending.route == "retry_scheduled":
                if not pending.retry_scheduled:
                    (
                        updated_task,
                        backoff_delay,
                        _retry_at,
                    ) = await self._retry_scheduler.schedule_retry(task)
                    pending.backoff_delay = backoff_delay
                    pending.retry_scheduled = True
                    next_attempt = updated_task.attempt
                else:
                    next_attempt = task.attempt + 1
                await self._dlq_publisher.publish_audit(pending.result)
                logger.info(
                    "webhook_retry_scheduled",
                    delivery_id=task.delivery_id,
                    tenant_id=task.tenant_id,
                    trace_id=task.trace_id,
                    attempt=task.attempt,
                    next_attempt=next_attempt,
                    http_status=pending.result.http_status,
                    failure_reason=pending.result.failure_reason,
                    backoff_delay_seconds=round(pending.backoff_delay, 3),
                )
                if entry_id is not None:
                    self._pending_outbox.pop(entry_id, None)
                return pending.result

            await self._dlq_publisher.publish_dlq(
                pending.result,
                task,
                idempotency_key=entry_id,
            )
            duration_ms = round((time.monotonic() - attempt_start) * 1000.0, 2)
            logger.warning(
                "webhook_routed_to_dlq",
                delivery_id=task.delivery_id,
                tenant_id=task.tenant_id,
                trace_id=task.trace_id,
                attempt=task.attempt,
                status_code=pending.result.http_status,
                failure_reason=pending.result.failure_reason,
                duration_ms=duration_ms,
            )
            if entry_id is not None:
                self._pending_outbox.pop(entry_id, None)
            return pending.result


def create_operational_app(
    state: WorkerState,
    *,
    openapi_path: Path | None = None,
) -> FastAPI:
    """Create the internal FastAPI app exposing probes, metrics, and OpenAPI docs."""
    app = FastAPI(
        title="RAG Webhook Delivery Worker",
        version="0.1.0",
        docs_url="/docs",
        redoc_url=None,
    )
    resolved_openapi_path = openapi_path or _DEFAULT_OPENAPI_PATH

    @app.get("/healthz")
    async def healthz() -> JSONResponse:
        return JSONResponse(status_code=200, content={"status": "alive"})

    @app.get("/ready")
    async def ready() -> JSONResponse:
        if state.draining:
            return JSONResponse(status_code=503, content={"status": "draining"})
        try:
            await state.redis_client.ping()
        except Exception:
            return JSONResponse(
                status_code=503,
                content={"status": "not_ready", "checks": {"redis": "error"}},
            )
        if state.draining:
            return JSONResponse(status_code=503, content={"status": "draining"})
        return JSONResponse(
            status_code=200,
            content={"status": "ready", "checks": {"redis": "ok"}},
        )

    @app.get("/metrics")
    async def metrics() -> Response:
        with contextlib.suppress(Exception):
            depth = await state.redis_client.zcard(state.retry_zset_key)
            WEBHOOK_DELAYED_QUEUE_DEPTH.set(depth)
        payload, content_type = render_prometheus_metrics()
        return Response(content=payload, media_type=content_type)

    @app.get("/openapi.yaml")
    async def openapi_yaml() -> Response:
        if not resolved_openapi_path.exists():
            return JSONResponse(status_code=404, content={"detail": "openapi.yaml not found"})
        return Response(
            content=resolved_openapi_path.read_text(encoding="utf-8"),
            media_type="application/yaml",
        )

    return app


def _build_secret_resolver(settings: Settings) -> SecretResolver:
    if settings.SIGNING_SECRETS_PATH:
        return FileSecretResolver(settings.SIGNING_SECRETS_PATH)
    return InMemorySecretResolver({})


def _install_uvloop() -> None:
    if sys.platform != "win32":
        import uvloop

        uvloop.install()


async def run_worker(settings: Settings | None = None) -> None:
    """Bootstrap dependencies and run operational HTTP server + stream consumer."""
    cfg = settings or get_settings()
    configure_logging(cfg.LOG_LEVEL)
    configure_tracing(cfg.SERVICE_NAME)

    redis_client = create_redis_client(cfg)
    state = WorkerState(redis_client=redis_client, retry_zset_key=cfg.RETRY_ZSET_KEY)

    dns_resolver = SafeDNSResolver(timeout_seconds=cfg.DNS_TIMEOUT_SECONDS)
    client_pool = WebhookClientPool(settings=cfg, dns_resolver=dns_resolver)
    tenant_bucket = TenantBucketManager(
        capacity=cfg.TENANT_BUCKET_CAPACITY,
        refill_rate=cfg.TENANT_BUCKET_REFILL_RATE,
        max_inflight=cfg.TENANT_MAX_INFLIGHT,
    )
    signer = WebhookSigner(secret_resolver=_build_secret_resolver(cfg))
    retry_scheduler = ZSetRetryScheduler(
        redis_client=redis_client,
        zset_key=cfg.RETRY_ZSET_KEY,
        base_seconds=cfg.BACKOFF_BASE_SECONDS,
        max_seconds=cfg.BACKOFF_MAX_SECONDS,
    )
    dlq_publisher = DLQPublisher(
        redis_client=redis_client,
        dlq_stream_key=cfg.DLQ_STREAM_KEY,
        audit_stream_key=cfg.AUDIT_STREAM_KEY,
    )
    handler = WebhookDeliveryHandler(
        tenant_bucket=tenant_bucket,
        signer=signer,
        client_pool=client_pool,
        retry_scheduler=retry_scheduler,
        dlq_publisher=dlq_publisher,
        max_retries=cfg.MAX_RETRIES,
    )
    consumer = StreamConsumer(
        redis_client=redis_client,
        handler=handler,
        stream_key=cfg.STREAM_KEY,
        consumer_group=cfg.CONSUMER_GROUP,
        consumer_name=cfg.CONSUMER_NAME,
        read_count=cfg.STREAM_READ_COUNT,
        block_ms=cfg.STREAM_BLOCK_MS,
        max_concurrent_dispatches=cfg.MAX_CONCURRENT_DISPATCHES,
    )

    app = create_operational_app(state)
    uvicorn_config = uvicorn.Config(
        app,
        host=cfg.HTTP_HOST,
        port=cfg.HTTP_PORT,
        log_config=None,
        access_log=False,
    )
    server = uvicorn.Server(uvicorn_config)

    stop_event = asyncio.Event()

    def _trigger_shutdown() -> None:
        state.draining = True
        stop_event.set()
        server.should_exit = True

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _trigger_shutdown)

    logger.info(
        "webhook_worker_started",
        stream_key=cfg.STREAM_KEY,
        consumer_group=cfg.CONSUMER_GROUP,
        http_port=cfg.HTTP_PORT,
    )

    task_results: list[Any] = []
    try:
        async with client_pool:
            consumer_task = asyncio.create_task(consumer.run(stop_event))
            server_task = asyncio.create_task(server.serve())
            await asyncio.wait(
                [consumer_task, server_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            _trigger_shutdown()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(consumer.drain(), timeout=cfg.SHUTDOWN_DRAIN_SECONDS)
            with contextlib.suppress(TimeoutError):
                task_results = list(
                    await asyncio.wait_for(
                        asyncio.gather(consumer_task, server_task, return_exceptions=True),
                        timeout=cfg.SHUTDOWN_DRAIN_SECONDS,
                    )
                )
            if not task_results:
                for child_task in (consumer_task, server_task):
                    if child_task.done() and not child_task.cancelled():
                        exc = child_task.exception()
                        if exc is not None:
                            task_results.append(exc)
    finally:
        await redis_client.aclose()
        logger.info("webhook_worker_stopped")

    for res in task_results:
        if isinstance(res, BaseException) and not isinstance(res, asyncio.CancelledError):
            raise res


def main() -> None:
    """Process entrypoint for ``worker``."""
    _install_uvloop()
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run_worker())


if __name__ == "__main__":
    main()
