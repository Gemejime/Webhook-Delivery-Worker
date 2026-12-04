"""Chaos tests for >64 KB response bombs and infinite chunked/gzip streams over real TCP sockets."""

import asyncio
import gzip
import io
import os
import sys
import tracemalloc
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import pytest

from internal.config.settings import Settings
from internal.transport.client_pool import WebhookClientPool
from internal.transport.response_guard import DEFAULT_MAX_RESPONSE_BYTES, ResponseBombError
from test.chaos._helpers import PINNED_PUBLIC_IP, LocalRedirectBackend, make_test_dns_resolver

# Pre-generate one 16 KB incompressible gzip chunk so streaming many of them
# simulates a >1 GB compressed payload without CPU-bottlenecking the event loop.
_INCOMPRESSIBLE_BLOCK = os.urandom(16384)
_GZIP_BUF = io.BytesIO()
with gzip.GzipFile(fileobj=_GZIP_BUF, mode="wb", compresslevel=1) as _gz:
    _gz.write(_INCOMPRESSIBLE_BLOCK)
_GZIP_CHUNK = _GZIP_BUF.getvalue()


@asynccontextmanager
async def _chaos_bomb_server() -> AsyncIterator[tuple[int, dict[str, int]]]:
    """Start a local raw asyncio HTTP server emitting response bombs."""
    stats = {"connections": 0, "server_disconnects": 0, "chunks_sent": 0}
    stop_event = asyncio.Event()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        stats["connections"] += 1
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=2.0)
            # Drain remaining request headers
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=2.0)
                if line in (b"\r\n", b"\n", b""):
                    break

            parts = request_line.decode("ascii", errors="replace").split()
            path = parts[1] if len(parts) >= 2 else "/"

            if path == "/content-length-bomb":
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 1073741824\r\nConnection: close\r\n\r\n"
                )
                await writer.drain()
                # Wait briefly to observe client-initiated disconnect
                await asyncio.sleep(0.05)
                return

            if path == "/infinite-chunked":
                writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
                await writer.drain()
                chunk = b"X" * 16384
                frame = f"{len(chunk):x}\r\n".encode("ascii") + chunk + b"\r\n"
                while not stop_event.is_set():
                    writer.write(frame)
                    await writer.drain()
                    stats["chunks_sent"] += 1
                    await asyncio.sleep(0.001)
                return

            if path == "/gzip-bomb":
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Encoding: gzip\r\n"
                    b"Transfer-Encoding: chunked\r\n\r\n"
                )
                await writer.drain()
                frame = f"{len(_GZIP_CHUNK):x}\r\n".encode("ascii") + _GZIP_CHUNK + b"\r\n"
                # Stream enough gzipped frames to simulate >1 GB if unchecked;
                # client must sever TCP socket as soon as wire bytes > 65,536.
                for _ in range(70000):
                    if stop_event.is_set():
                        break
                    writer.write(frame)
                    await writer.drain()
                    stats["chunks_sent"] += 1
                    await asyncio.sleep(0.001)
                if not stop_event.is_set():
                    writer.write(b"0\r\n\r\n")
                    await writer.drain()
                return

            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            await writer.drain()
        except (ConnectionResetError, BrokenPipeError, TimeoutError, OSError):
            stats["server_disconnects"] += 1
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = int(server.sockets[0].getsockname()[1])
    try:
        yield port, stats
    finally:
        stop_event.set()
        server.close()
        await server.wait_closed()


async def test_content_length_bomb_aborts_before_reading_body() -> None:
    """Verify Content-Length > 64 KB triggers immediate abort with bytes_read == 0."""
    async with _chaos_bomb_server() as (port, _stats):
        backend = LocalRedirectBackend(local_port=port)
        dns = make_test_dns_resolver()
        settings = Settings(HTTP_READ_TIMEOUT_SECONDS=2.0, HTTP_CONNECT_TIMEOUT_SECONDS=2.0)

        async with WebhookClientPool(
            settings=settings, dns_resolver=dns, inner_backend=backend
        ) as pool:
            with pytest.raises(ResponseBombError) as exc_info:
                await pool.post_webhook(
                    "http://bomb.example.com/content-length-bomb",
                    content=b'{"event":"ping"}',
                    headers={"Content-Type": "application/json"},
                )

    assert exc_info.value.bytes_read == 0
    assert exc_info.value.max_bytes == DEFAULT_MAX_RESPONSE_BYTES
    assert backend.dialed_targets == [(PINNED_PUBLIC_IP, 80)]


@pytest.mark.parametrize("path", ["/infinite-chunked", "/gzip-bomb"])
async def test_streaming_bomb_severs_tcp_socket_with_flat_memory(path: str) -> None:
    """Verify infinite chunked and >1 GB gzip streams are severed at >64 KB with flat heap."""
    tracemalloc.start()
    try:
        baseline_current, _ = tracemalloc.get_traced_memory()
        if sys.platform != "win32":
            import resource

            rss_multiplier = 1 if sys.platform == "darwin" else 1024
            rss_before_bytes = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * rss_multiplier
        else:
            rss_before_bytes = 0

        async with _chaos_bomb_server() as (port, stats):
            backend = LocalRedirectBackend(local_port=port)
            dns = make_test_dns_resolver()
            settings = Settings(HTTP_READ_TIMEOUT_SECONDS=2.0, HTTP_CONNECT_TIMEOUT_SECONDS=2.0)

            async with WebhookClientPool(
                settings=settings, dns_resolver=dns, inner_backend=backend
            ) as pool:
                with pytest.raises(ResponseBombError) as exc_info:
                    await pool.post_webhook(
                        f"http://bomb.example.com{path}",
                        content=b'{"event":"ping"}',
                        headers={"Content-Type": "application/json"},
                    )

        after_current, peak_bytes = tracemalloc.get_traced_memory()
        peak_delta = peak_bytes - baseline_current

        assert exc_info.value.bytes_read > DEFAULT_MAX_RESPONSE_BYTES
        assert exc_info.value.max_bytes == DEFAULT_MAX_RESPONSE_BYTES
        assert backend.dialed_targets == [(PINNED_PUBLIC_IP, 80)]
        # Server must stop well before streaming 70k chunks (~1.1 GB)
        assert stats["chunks_sent"] < 64
        # Traced heap peak must remain tiny (< 8 MiB)
        assert peak_delta < 8 * 1024 * 1024
        assert (after_current - baseline_current) < 4 * 1024 * 1024
        if sys.platform != "win32":
            import resource

            rss_multiplier = 1 if sys.platform == "darwin" else 1024
            rss_after_bytes = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * rss_multiplier
            # Verify RSS growth stays < 64 MiB (normalized to bytes on Linux and macOS)
            assert (rss_after_bytes - rss_before_bytes) < 64 * 1024 * 1024
    finally:
        tracemalloc.stop()
