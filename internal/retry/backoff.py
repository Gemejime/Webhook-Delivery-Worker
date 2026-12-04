"""Exponential backoff with full jitter for non-blocking delayed retries."""

import math
import secrets

_RNG = secrets.SystemRandom()


def compute_backoff_delay(
    attempt: int,
    *,
    base_seconds: float = 1.0,
    max_seconds: float = 60.0,
) -> float:
    """Compute truncated exponential backoff with full jitter.

    Returns a randomized delay in ``[0.0, min(max_seconds, base_seconds * 2^attempt)]``
    for ``attempt >= 1``.
    """
    if attempt < 1:
        raise ValueError(f"attempt must be >= 1, got {attempt}")
    if not math.isfinite(base_seconds) or base_seconds <= 0.0:
        raise ValueError(f"base_seconds must be finite and > 0.0, got {base_seconds}")
    if not math.isfinite(max_seconds) or max_seconds <= 0.0:
        raise ValueError(f"max_seconds must be finite and > 0.0, got {max_seconds}")

    try:
        scaled = math.ldexp(base_seconds, attempt)
    except OverflowError:
        scaled = max_seconds
    cap = min(max_seconds, scaled)

    return float(_RNG.uniform(0.0, cap))
