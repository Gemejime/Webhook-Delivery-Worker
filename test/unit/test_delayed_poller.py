"""Unit tests for the atomic Redis Lua delayed retry poller."""

import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

from internal.telemetry.metrics import WEBHOOK_DELAYED_QUEUE_DEPTH


def _load_poller_module() -> ModuleType:
    module_name = "delayed_poller_main"
    if module_name in sys.modules:
        return sys.modules[module_name]
    path = Path(__file__).resolve().parents[2] / "cmd" / "delayed_poller" / "main.py"
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


_poller_mod = _load_poller_module()
DelayedRetryPoller = _poller_mod.DelayedRetryPoller
LUA_POP_DUE_RETRIES = _poller_mod.LUA_POP_DUE_RETRIES


class FakeLuaPollerRedis:
    def __init__(self, *, due_items: list[str] | None = None, remaining_depth: int = 0) -> None:
        self.due_items = list(due_items or [])
        self.remaining_depth = remaining_depth
        self.eval_calls: list[tuple[str, int, tuple[Any, ...]]] = []
        self.requeued_to_stream: list[str] = []

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> int:
        self.eval_calls.append((script, numkeys, keys_and_args))
        batch_size = int(keys_and_args[3])
        moved = self.due_items[:batch_size]
        self.due_items = self.due_items[batch_size:]
        self.requeued_to_stream.extend(moved)
        return len(moved)

    async def zcard(self, name: str) -> int:
        return self.remaining_depth


def test_lua_script_is_atomic_zrange_zrem_xadd() -> None:
    assert "ZRANGEBYSCORE" in LUA_POP_DUE_RETRIES
    assert "ZREM" in LUA_POP_DUE_RETRIES
    assert "XADD" in LUA_POP_DUE_RETRIES
    assert "KEYS[1]" in LUA_POP_DUE_RETRIES
    assert "KEYS[2]" in LUA_POP_DUE_RETRIES
    assert "'task'" in LUA_POP_DUE_RETRIES


async def test_poller_moves_due_items_and_updates_depth_gauge() -> None:
    redis = FakeLuaPollerRedis(due_items=['{"id":1}', '{"id":2}'], remaining_depth=3)
    poller = DelayedRetryPoller(
        redis_client=redis,
        zset_key="webhook:retry:zset",
        stream_key="webhook:delivery:stream",
        batch_size=50,
        poll_interval_seconds=0.25,
        clock=lambda: 1700000010.5,
    )

    moved = await poller.poll_once()

    assert moved == 2
    assert redis.requeued_to_stream == ['{"id":1}', '{"id":2}']
    assert len(redis.eval_calls) == 1
    script, numkeys, args = redis.eval_calls[0]
    assert script == LUA_POP_DUE_RETRIES
    assert numkeys == 2
    assert args == ("webhook:retry:zset", "webhook:delivery:stream", "1700000010.5", "50")
    assert WEBHOOK_DELAYED_QUEUE_DEPTH._value.get() == 3


async def test_poller_handles_empty_zset() -> None:
    redis = FakeLuaPollerRedis(due_items=[], remaining_depth=0)
    poller = DelayedRetryPoller(redis_client=redis, clock=lambda: 1700000020.0)

    moved = await poller.poll_once()

    assert moved == 0
    assert redis.requeued_to_stream == []
    assert WEBHOOK_DELAYED_QUEUE_DEPTH._value.get() == 0


async def test_poller_preserves_moved_count_when_zcard_fails() -> None:
    class _ZCardFailingRedis(FakeLuaPollerRedis):
        async def zcard(self, name: str) -> int:
            raise RuntimeError("zcard unavailable")

    redis = _ZCardFailingRedis(due_items=['{"id":1}'], remaining_depth=5)
    poller = DelayedRetryPoller(redis_client=redis, clock=lambda: 1700000030.0)

    moved = await poller.poll_once()

    assert moved == 1
    assert redis.requeued_to_stream == ['{"id":1}']
