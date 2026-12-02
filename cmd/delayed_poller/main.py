"""Lightweight companion process moving due retries from ZSET to Redis Stream."""

import asyncio
import contextlib
import signal
import sys
import time
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from redis.asyncio import Redis

from internal.config.settings import Settings, get_settings
from internal.telemetry.logging import configure_logging, get_logger
from internal.telemetry.metrics import WEBHOOK_DELAYED_QUEUE_DEPTH

logger = get_logger(__name__)

# Pop due retry entries in ascending due-time score order (with Redis's
# lexicographic member tie-break for equal scores) and re-enqueue them into
# the primary stream with XADD before ZREM so an XADD failure leaves members
# in the ZSET for a later poll.
LUA_POP_DUE_RETRIES = """
local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #items > 0 then
    for _, item in ipairs(items) do
        redis.call('XADD', KEYS[2], '*', 'task', item)
    end
    redis.call('ZREM', KEYS[1], unpack(items))
end
return #items
"""


class AsyncRedisPollerClient(Protocol):
    """Minimal async Redis client protocol for atomic ZSET polling."""

    def eval(
        self,
        script: str,
        numkeys: int,
        *keys_and_args: Any,
    ) -> Awaitable[Any]: ...

    def zcard(self, name: str) -> Awaitable[int]: ...


class DelayedRetryPoller:
    """Polls ``webhook:retry:zset`` and pushes due tasks back to ``webhook:delivery:stream``."""

    def __init__(
        self,
        *,
        redis_client: AsyncRedisPollerClient,
        zset_key: str = "webhook:retry:zset",
        stream_key: str = "webhook:delivery:stream",
        batch_size: int = 100,
        poll_interval_seconds: float = 0.5,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if poll_interval_seconds <= 0.0:
            raise ValueError("poll_interval_seconds must be > 0.0")

        self._redis = redis_client
        self._zset_key = zset_key
        self._stream_key = stream_key
        self._batch_size = batch_size
        self._poll_interval_seconds = poll_interval_seconds
        self._clock = clock

    async def poll_once(self) -> int:
        """Atomically pop due tasks from ZSET and enqueue them to the primary stream."""
        now_epoch = self._clock()
        raw_moved = await self._redis.eval(
            LUA_POP_DUE_RETRIES,
            2,
            self._zset_key,
            self._stream_key,
            str(now_epoch),
            str(self._batch_size),
        )
        moved = len(raw_moved) if isinstance(raw_moved, list | tuple) else int(raw_moved or 0)

        depth: int | None = None
        try:
            depth = await self._redis.zcard(self._zset_key)
            WEBHOOK_DELAYED_QUEUE_DEPTH.set(depth)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "delayed_poller_depth_refresh_failed",
                error_type=type(exc).__name__,
            )

        if moved > 0:
            logger.info(
                "delayed_retries_requeued",
                moved_count=moved,
                remaining_zset_depth=depth,
            )
        return moved

    async def run(self, stop_event: asyncio.Event) -> None:
        """Continuously poll for due retries until ``stop_event`` is set."""
        while not stop_event.is_set():
            try:
                moved = await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error(
                    "delayed_poller_iteration_failed",
                    error_type=type(exc).__name__,
                )
                moved = 0

            if moved < self._batch_size:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop_event.wait(),
                        timeout=self._poll_interval_seconds,
                    )


def _install_uvloop() -> None:
    if sys.platform != "win32":
        import uvloop

        uvloop.install()


async def run_poller(settings: Settings | None = None) -> None:
    """Initialize Redis client and run the delayed retry poller until shutdown."""
    cfg = settings or get_settings()
    configure_logging(cfg.LOG_LEVEL)

    redis_client = Redis.from_url(cfg.REDIS_URL, decode_responses=False)
    poller = DelayedRetryPoller(
        redis_client=redis_client,
        zset_key=cfg.RETRY_ZSET_KEY,
        stream_key=cfg.STREAM_KEY,
        batch_size=cfg.POLLER_BATCH_SIZE,
        poll_interval_seconds=cfg.POLLER_INTERVAL_SECONDS,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    logger.info(
        "delayed_poller_started",
        zset_key=cfg.RETRY_ZSET_KEY,
        stream_key=cfg.STREAM_KEY,
        batch_size=cfg.POLLER_BATCH_SIZE,
    )
    try:
        await poller.run(stop_event)
    finally:
        await redis_client.aclose()
        logger.info("delayed_poller_stopped")


def main() -> None:
    """Process entrypoint for ``delayed_poller``."""
    _install_uvloop()
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run_poller())


if __name__ == "__main__":
    main()
