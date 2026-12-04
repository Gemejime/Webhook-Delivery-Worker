"""Per-tenant local token bucket and in-flight concurrency bulkhead."""

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field


class TenantBulkheadError(RuntimeError):
    """Base error for tenant bulkhead rejections."""

    def __init__(self, message: str, *, tenant_id: str, reason: str) -> None:
        super().__init__(message)
        self.tenant_id = tenant_id
        self.reason = reason


class TenantRateLimitError(TenantBulkheadError):
    """Raised when a tenant exceeds its local token bucket admission rate."""

    def __init__(self, tenant_id: str) -> None:
        super().__init__(
            f"Tenant {tenant_id} exceeded local token bucket rate limit",
            tenant_id=tenant_id,
            reason="tenant_rate_limited",
        )


class TenantConcurrencyLimitError(TenantBulkheadError):
    """Raised when a tenant exceeds its maximum in-flight concurrency."""

    def __init__(self, tenant_id: str) -> None:
        super().__init__(
            f"Tenant {tenant_id} exceeded max in-flight concurrency",
            tenant_id=tenant_id,
            reason="tenant_max_inflight",
        )


@dataclass(slots=True)
class _TenantState:
    tokens: float
    last_refill: float
    inflight: int = 0
    semaphore: asyncio.Semaphore = field(init=False)
    max_inflight: int = 25

    def __post_init__(self) -> None:
        self.semaphore = asyncio.Semaphore(self.max_inflight)


class TenantBucketManager:
    """In-memory per-tenant token bucket + in-flight concurrency limiter.

    Enforces:
    - Token bucket admission rate (``capacity`` burst, ``refill_rate`` tokens/s).
    - Bounded per-tenant in-flight concurrency (``max_inflight``) with
      unconditional ``try ... finally`` release on success, error, or cancellation.
    """

    def __init__(
        self,
        *,
        capacity: int = 50,
        refill_rate: float = 25.0,
        max_inflight: int = 25,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be > 0")
        if refill_rate <= 0.0:
            raise ValueError("refill_rate must be > 0")
        if max_inflight <= 0:
            raise ValueError("max_inflight must be > 0")

        self._capacity = float(capacity)
        self._refill_rate = refill_rate
        self._max_inflight = max_inflight
        self._clock = clock
        self._tenants: dict[str, _TenantState] = {}

    def _get_state(self, tenant_id: str) -> _TenantState:
        state = self._tenants.get(tenant_id)
        if state is None:
            state = _TenantState(
                tokens=self._capacity,
                last_refill=self._clock(),
                max_inflight=self._max_inflight,
            )
            self._tenants[tenant_id] = state
        return state

    def _refill(self, state: _TenantState) -> None:
        now = self._clock()
        elapsed = max(0.0, now - state.last_refill)
        if elapsed > 0.0:
            state.tokens = min(self._capacity, state.tokens + elapsed * self._refill_rate)
            state.last_refill = now

    def try_acquire_token(self, tenant_id: str) -> bool:
        """Attempt to consume 1 token from ``tenant_id``'s bucket without blocking."""
        state = self._get_state(tenant_id)
        self._refill(state)
        if state.tokens >= 1.0:
            state.tokens -= 1.0
            return True
        return False

    def available_tokens(self, tenant_id: str) -> float:
        """Return current refilled token count for ``tenant_id``."""
        state = self._get_state(tenant_id)
        self._refill(state)
        return state.tokens

    def active_inflight(self, tenant_id: str) -> int:
        """Return current number of in-flight dispatches for ``tenant_id``."""
        state = self._tenants.get(tenant_id)
        return 0 if state is None else state.inflight

    @asynccontextmanager
    async def acquire(
        self,
        tenant_id: str,
        *,
        wait_for_slot: bool = False,
    ) -> AsyncIterator[None]:
        """Acquire a rate token and in-flight slot for ``tenant_id``.

        Tokens count admitted dispatches: if ``wait_for_slot`` is ``False`` and
        the tenant is already at its concurrency limit, the consumed token is
        refunded before raising ``TenantConcurrencyLimitError``. Releases the
        in-flight slot unconditionally in ``finally`` even if the wrapped
        coroutine raises or is cancelled.
        """
        if not self.try_acquire_token(tenant_id):
            raise TenantRateLimitError(tenant_id)

        state = self._get_state(tenant_id)
        if not wait_for_slot and (state.inflight >= self._max_inflight or state.semaphore.locked()):
            state.tokens = min(self._capacity, state.tokens + 1.0)
            raise TenantConcurrencyLimitError(tenant_id)

        await state.semaphore.acquire()
        state.inflight += 1
        try:
            yield
        finally:
            state.inflight -= 1
            state.semaphore.release()
