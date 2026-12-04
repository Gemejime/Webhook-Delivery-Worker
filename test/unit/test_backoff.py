"""Unit tests for full-jitter truncated exponential backoff."""

import pytest

from internal.retry.backoff import compute_backoff_delay


@pytest.mark.parametrize("attempt", [1, 2, 3, 4, 5])
def test_backoff_bounds_for_attempts_1_to_5(attempt: int) -> None:
    base = 1.0
    maximum = 60.0
    upper_bound = min(maximum, base * float(2**attempt))

    for _ in range(50):
        delay = compute_backoff_delay(attempt, base_seconds=base, max_seconds=maximum)
        assert 0.0 <= delay <= upper_bound


def test_backoff_respects_max_seconds_cap_and_large_attempts() -> None:
    for attempt in (6, 10, 64, 128):
        delay = compute_backoff_delay(attempt, base_seconds=1.0, max_seconds=60.0)
        assert 0.0 <= delay <= 60.0

    small_base_delay = compute_backoff_delay(64, base_seconds=1e-30, max_seconds=60.0)
    assert 0.0 <= small_base_delay < 1e-9


@pytest.mark.parametrize(
    ("attempt", "base", "maximum"),
    [
        (0, 1.0, 60.0),
        (-1, 1.0, 60.0),
        (1, 0.0, 60.0),
        (1, -0.5, 60.0),
        (1, 1.0, 0.0),
        (1, 1.0, -10.0),
    ],
)
def test_backoff_rejects_invalid_inputs(attempt: int, base: float, maximum: float) -> None:
    with pytest.raises(ValueError):
        compute_backoff_delay(attempt, base_seconds=base, max_seconds=maximum)
