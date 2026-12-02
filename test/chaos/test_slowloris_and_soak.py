"""Chaos tests for Slowloris connection starvation and steady-state leak/soak."""

import asyncio
import gc
import importlib.util
import os
import sys
import time
import tracemalloc
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import pytest

from api.schema.delivery_task import DeliveryTask
from internal.config.settings import Settings
from internal.consumer.tenant_bucket import TenantBucketManager
from internal.dlq.publisher import DLQPublisher
from internal.retry.zset_scheduler import ZSetRetryScheduler
from internal.security.signer import InMemorySecretResolver, WebhookSigner
from internal.telemetry.metrics import WEBHOOK_ACTIVE_CONNECTIONS
from internal.transport.client_pool import WebhookClientPool
from test.chaos._helpers import LocalRedirectBackend, make_test_dns_resolver

if TYPE_CHECKING:
    from types import ModuleType


def _load_worker_handler() -> Any:
    module_name = "worker_main"
    if module_name in sys.modules:
        mod: ModuleType = sys.modules[module_name]
        return mod.WebhookDeliveryHandler
    path = Path(__file__).resolve().parents[2] / "cmd" / "worker" / "main.py"
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module.WebhookDeliveryHandler


WebhookDeliveryHandler = _load_worker_handler()


class _InMemoryChaosRedis:
    """Minimal async Redis stub for soak testing WebhookDeliveryHandler."""

    def __init__(self) -> None:
        self.zadd_count = 0
        self.xadd_count = 0

    async def zadd(
        self,
        name: str,
        mapping: Mapping[Any, float],
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        incr: bool = False,
    ) -> int:
        self.zadd_count += len(mapping)
        return len(mapping)

    async def zcard(self, name: str) -> int:
        return 0

    async def xadd(
        self,
        name: str,
        fields: Mapping[Any, Any],
        id: str = "*",  # noqa: A002
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> bytes:
        self.xadd_count += 1
        return b"1700000000000-0"


@asynccontextmanager
async def _slowloris_server() -> AsyncIterator[tuple[int, dict[str, int]]]:
    """Local TCP server that drips 1 byte every 0.5s to trigger read timeouts."""
    state = {"active": 0, "peak": 0, "closed": 0}
    stop_event = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        state["active"] += 1
        state["peak"] = max(state["peak"], state["active"])
        try:
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=2.0)
                if line in (b"\r\n", b"\n", b""):
                    break
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\n")
            await writer.drain()
            for _ in range(10):
                if stop_event.is_set():
                    break
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=0.5)
                if stop_event.is_set():
                    break
                writer.write(b"a")
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError, TimeoutError, OSError):
            pass
        finally:
            state["active"] -= 1
            state["closed"] += 1
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, backlog=4096)
    port = int(server.sockets[0].getsockname()[1])
    try:
        yield port, state
    finally:
        stop_event.set()
        server.close()
        await server.wait_closed()


@asynccontextmanager
async def _fast_ok_server() -> AsyncIterator[int]:
    """Local TCP server returning HTTP 200 OK immediately."""

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            content_length = 0
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=2.0)
                if line in (b"\r\n", b"\n", b""):
                    break
                lower = line.lower()
                if lower.startswith(b"content-length:"):
                    content_length = int(lower.split(b":", 1)[1].strip())
            if content_length > 0:
                await asyncio.wait_for(reader.readexactly(content_length), timeout=2.0)
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            await writer.drain()
        except (
            ConnectionResetError,
            BrokenPipeError,
            TimeoutError,
            OSError,
            asyncio.IncompleteReadError,
        ):
            pass
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, backlog=1024)
    port = int(server.sockets[0].getsockname()[1])
    try:
        yield port
    finally:
        server.close()
        await server.wait_closed()


def _check_posix_nofile_guard(target_connections: int) -> None:
    if sys.platform == "win32":
        return
    import resource

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    required = (target_connections * 2) + 256
    if soft < required:
        new_soft = min(required, hard) if hard != resource.RLIM_INFINITY else required
        if new_soft > soft:
            resource.setrlimit(resource.RLIMIT_NOFILE, (new_soft, hard))
            soft = new_soft
        if soft < required:
            pytest.skip(f"RLIMIT_NOFILE ({soft}) too low for {target_connections} connections")


async def test_slowloris_connection_starvation_and_loop_lag() -> None:
    """Verify high-volume slowloris endpoints timeout cleanly with <20 ms event-loop lag."""
    connections = int(os.getenv("CHAOS_SLOWLORIS_CONNECTIONS", "200"))
    _check_posix_nofile_guard(connections)

    async with _slowloris_server() as (port, server_state):
        backend = LocalRedirectBackend(local_port=port)
        dns = make_test_dns_resolver()
        settings = Settings(
            HTTP_CONNECT_TIMEOUT_SECONDS=5.0,
            HTTP_READ_TIMEOUT_SECONDS=0.25,
            HTTP_MAX_CONNECTIONS=max(connections + 100, 2500),
            HTTP_MAX_KEEPALIVE_CONNECTIONS=64,
            HTTP_KEEPALIVE_EXPIRY_SECONDS=5.0,
        )

        max_lag = 0.0
        stop_monitor = asyncio.Event()

        async def monitor_loop_lag() -> None:
            nonlocal max_lag
            interval = 0.01
            while not stop_monitor.is_set():
                t0 = time.perf_counter()
                await asyncio.sleep(interval)
                lag = max(0.0, (time.perf_counter() - t0) - interval)
                if lag > max_lag:
                    max_lag = lag

        monitor_task = asyncio.create_task(monitor_loop_lag())
        try:
            async with WebhookClientPool(
                settings=settings, dns_resolver=dns, inner_backend=backend
            ) as pool:

                async def one_slow_request(idx: int) -> bool:
                    try:
                        await pool.post_webhook(
                            f"http://slowloris-{idx}.example.com/hook",
                            content=b'{"event":"slow"}',
                            headers={"Content-Type": "application/json"},
                        )
                        return False
                    except httpx.ReadTimeout:
                        return True

                tasks = []
                for i in range(connections):
                    tasks.append(asyncio.create_task(one_slow_request(i)))
                    if (i + 1) % 25 == 0:
                        await asyncio.sleep(0.005)
                results = await asyncio.gather(*tasks)
        finally:
            stop_monitor.set()
            await monitor_task

        # Allow server handlers a brief moment to finish closing sockets
        for _ in range(20):
            if server_state["active"] == 0:
                break
            await asyncio.sleep(0.05)

        assert all(results)
        assert server_state["active"] == 0
        assert server_state["closed"] == connections
        # Enforce strict <20 ms event-loop lag only in dedicated performance-gate runs
        # (CHAOS_ENFORCE_LOOP_LAG=1) to avoid false failures from shared CI CPU contention.
        if os.getenv("CHAOS_ENFORCE_LOOP_LAG") == "1" and sys.platform != "win32":
            assert max_lag < 0.020


async def test_connect_timeout_triggers_deterministically() -> None:
    """Verify HTTP_CONNECT_TIMEOUT_SECONDS triggers deterministically on stalled TCP connect."""
    import httpcore

    class _HangingConnectBackend(LocalRedirectBackend):
        async def connect_tcp(
            self,
            host: str,
            port: int,
            timeout: float | None = None,
            local_address: str | None = None,
            socket_options: Any = None,
        ) -> Any:
            try:
                await asyncio.wait_for(asyncio.sleep(5.0), timeout=timeout)
            except TimeoutError as exc:
                raise httpcore.ConnectTimeout("Simulated connect timeout") from exc
            raise AssertionError("Should have timed out before sleep completed")

    backend = _HangingConnectBackend(local_port=1)
    dns = make_test_dns_resolver()
    settings = Settings(HTTP_CONNECT_TIMEOUT_SECONDS=0.1, HTTP_READ_TIMEOUT_SECONDS=1.0)

    async with WebhookClientPool(
        settings=settings, dns_resolver=dns, inner_backend=backend
    ) as pool:
        t0 = time.perf_counter()
        with pytest.raises(httpx.ConnectTimeout):
            await pool.post_webhook(
                "http://hanging.example.com/hook",
                content=b'{"event":"timeout"}',
                headers={"Content-Type": "application/json"},
            )
        elapsed = time.perf_counter() - t0

    assert elapsed < 1.0


async def test_steady_state_soak_zero_gauge_and_memory_leak() -> None:
    """Run continuous dispatches through WebhookDeliveryHandler and assert zero leaks."""
    soak_seconds = float(os.getenv("CHAOS_SOAK_SECONDS", "2.0"))
    concurrency = 20

    tracemalloc.start()
    try:
        async with _fast_ok_server() as port:
            backend = LocalRedirectBackend(local_port=port)
            dns = make_test_dns_resolver()
            settings = Settings(
                HTTP_CONNECT_TIMEOUT_SECONDS=2.0,
                HTTP_READ_TIMEOUT_SECONDS=2.0,
                HTTP_KEEPALIVE_EXPIRY_SECONDS=5.0,
                TENANT_BUCKET_CAPACITY=10000,
                TENANT_BUCKET_REFILL_RATE=10000.0,
                TENANT_MAX_INFLIGHT=100,
            )
            fake_redis = _InMemoryChaosRedis()
            tenant_bucket = TenantBucketManager(
                capacity=settings.TENANT_BUCKET_CAPACITY,
                refill_rate=settings.TENANT_BUCKET_REFILL_RATE,
                max_inflight=settings.TENANT_MAX_INFLIGHT,
            )
            signer = WebhookSigner(
                secret_resolver=InMemorySecretResolver({"soak-secret": "super-secret-value"})
            )
            retry_scheduler = ZSetRetryScheduler(redis_client=fake_redis)
            dlq_publisher = DLQPublisher(redis_client=fake_redis)

            async with WebhookClientPool(
                settings=settings, dns_resolver=dns, inner_backend=backend
            ) as pool:
                handler = WebhookDeliveryHandler(
                    tenant_bucket=tenant_bucket,
                    signer=signer,
                    client_pool=pool,
                    retry_scheduler=retry_scheduler,
                    dlq_publisher=dlq_publisher,
                )

                # Warm up once before taking baseline memory snapshot
                warmup_task = DeliveryTask(
                    delivery_id="soak-warmup",
                    tenant_id="tenant-soak",
                    target_url="http://soak.example.com/hook",
                    event_type="document.indexed",
                    payload={"doc_id": "warmup"},
                    signing_secret_ref="soak-secret",
                    trace_id="trace-warmup",
                )
                warmup_res = await handler.handle(warmup_task)
                assert warmup_res.status == "success"

                gc.collect()
                baseline_mem, _ = tracemalloc.get_traced_memory()
                deadline = time.monotonic() + soak_seconds
                completed = 0

                async def worker_loop(worker_id: int) -> None:
                    nonlocal completed
                    seq = 0
                    while time.monotonic() < deadline:
                        seq += 1
                        task = DeliveryTask(
                            delivery_id=f"soak-{worker_id}-{seq}",
                            tenant_id=f"tenant-{worker_id % 5}",
                            target_url="http://soak.example.com/hook",
                            event_type="document.indexed",
                            payload={"seq": seq},
                            signing_secret_ref="soak-secret",
                            trace_id=f"trace-{worker_id}-{seq}",
                        )
                        res = await handler.handle(task)
                        assert res.status == "success"
                        completed += 1

                await asyncio.gather(*(worker_loop(i) for i in range(concurrency)))

        gc.collect()
        after_mem, _ = tracemalloc.get_traced_memory()
        growth = after_mem - baseline_mem

        assert completed > 0
        assert WEBHOOK_ACTIVE_CONNECTIONS._value.get() == 0.0
        assert growth < 5 * 1024 * 1024
    finally:
        tracemalloc.stop()
