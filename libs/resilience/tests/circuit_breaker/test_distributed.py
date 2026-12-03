"""Tests for resilience.circuit_breaker.distributed.DistributedBreaker.

Decision table for allow() while state is OPEN:

    opened_at | elapsed vs timeout | expected
    ----------|--------------------|------------------
    None      | n/a                | -> HALF_OPEN
    float     | elapsed <  timeout | -> raise CircuitOpen
    float     | elapsed == timeout | -> HALF_OPEN   (boundary)
    float     | elapsed >  timeout | -> HALF_OPEN

Each row holds the other conditions constant so a mutation of the
comparison operator or the None branch fails at least one test.
"""

import time

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from resilience.circuit_breaker.base import BreakerState, CircuitOpen
from resilience.circuit_breaker.distributed import DistributedBreaker

TIMEOUT = 60.0


@pytest.fixture
def breaker() -> DistributedBreaker:
    return DistributedBreaker(
        failure_threshold=3, timeout_secs=TIMEOUT, tracked_exceptions=(ConnectionError,)
    )


def test_new_breaker_starts_closed(breaker: DistributedBreaker) -> None:
    """GIVEN a new DistributedBreaker
    WHEN I read its state
    THEN the state is CLOSED.
    """
    assert breaker.state == BreakerState.CLOSED


def test_allow_returns_when_state_is_closed(breaker: DistributedBreaker) -> None:
    """GIVEN the breaker is CLOSED
    WHEN I call allow with an old opened_at
    THEN the call returns without raising and the state stays CLOSED.
    """
    breaker.allow(opened_at=0.0)
    assert breaker.state == BreakerState.CLOSED


def test_allow_returns_when_state_is_half_open(breaker: DistributedBreaker) -> None:
    """GIVEN the breaker is HALF_OPEN
    WHEN I call allow
    THEN the call returns without raising and the state stays HALF_OPEN.
    """
    breaker.sync_state(BreakerState.HALF_OPEN)
    breaker.allow(opened_at=time.time())
    assert breaker.state == BreakerState.HALF_OPEN


def test_allow_moves_open_to_half_open_when_opened_at_is_none(
    breaker: DistributedBreaker,
) -> None:
    """GIVEN the breaker is OPEN and the store has no opened_at
    WHEN I call allow with opened_at=None
    THEN the state becomes HALF_OPEN.
    """
    breaker.sync_state(BreakerState.OPEN)
    breaker.allow(opened_at=None)
    assert breaker.state == BreakerState.HALF_OPEN


def test_allow_raises_when_still_within_cooldown(breaker: DistributedBreaker) -> None:
    """GIVEN the breaker is OPEN and the cooldown has not elapsed
    WHEN I call allow
    THEN CircuitOpen is raised and the state stays OPEN.
    """
    breaker.sync_state(BreakerState.OPEN)
    just_now = time.time() - (TIMEOUT - 1.0)
    with pytest.raises(CircuitOpen):
        breaker.allow(opened_at=just_now)
    assert breaker.state == BreakerState.OPEN


def test_allow_moves_open_to_half_open_at_exact_timeout(
    breaker: DistributedBreaker,
) -> None:
    """GIVEN the breaker is OPEN and elapsed equals timeout exactly
    WHEN I call allow
    THEN the state becomes HALF_OPEN (boundary: mutation of >= to > must fail here).
    """
    breaker.sync_state(BreakerState.OPEN)
    opened_at = time.time() - TIMEOUT
    breaker.allow(opened_at=opened_at)
    assert breaker.state == BreakerState.HALF_OPEN


def test_allow_moves_open_to_half_open_when_cooldown_elapsed(
    breaker: DistributedBreaker,
) -> None:
    """GIVEN the breaker is OPEN and elapsed exceeds timeout
    WHEN I call allow
    THEN the state becomes HALF_OPEN.
    """
    breaker.sync_state(BreakerState.OPEN)
    opened_at = time.time() - (TIMEOUT + 1.0)
    breaker.allow(opened_at=opened_at)
    assert breaker.state == BreakerState.HALF_OPEN


def test_fail_without_count_raises(breaker: DistributedBreaker) -> None:
    """GIVEN a DistributedBreaker
    WHEN I call fail without a count
    THEN ValueError is raised.
    """
    with pytest.raises(ValueError):
        breaker.fail()


def test_fail_below_threshold_stays_closed(breaker: DistributedBreaker) -> None:
    """GIVEN the breaker is CLOSED
    WHEN I call fail with count below the threshold
    THEN the state stays CLOSED.
    """
    breaker.fail(2)
    assert breaker.state == BreakerState.CLOSED


def test_fail_at_exact_threshold_opens(breaker: DistributedBreaker) -> None:
    """GIVEN the breaker is CLOSED
    WHEN I call fail with count equal to the threshold
    THEN the state becomes OPEN (boundary: mutation of >= to > must fail here).
    """
    breaker.fail(3)
    assert breaker.state == BreakerState.OPEN


def test_fail_above_threshold_opens(breaker: DistributedBreaker) -> None:
    """GIVEN the breaker is CLOSED
    WHEN I call fail with count above the threshold
    THEN the state becomes OPEN.
    """
    breaker.fail(4)
    assert breaker.state == BreakerState.OPEN


def test_fail_in_half_open_opens_below_threshold(breaker: DistributedBreaker) -> None:
    """GIVEN the breaker is HALF_OPEN
    WHEN I call fail with count below the threshold
    THEN the state becomes OPEN because a failed trial always opens.
    """
    breaker.sync_state(BreakerState.HALF_OPEN)
    breaker.fail(0)
    assert breaker.state == BreakerState.OPEN


def test_reset_returns_breaker_to_closed(breaker: DistributedBreaker) -> None:
    """GIVEN the breaker is OPEN
    WHEN I call reset
    THEN the state becomes CLOSED.
    """
    breaker.sync_state(BreakerState.OPEN)
    breaker.reset()
    assert breaker.state == BreakerState.CLOSED


def test_sync_state_adopts_the_given_state(breaker: DistributedBreaker) -> None:
    """GIVEN a breaker in any state
    WHEN I call sync_state with OPEN
    THEN the state becomes OPEN.
    """
    breaker.sync_state(BreakerState.OPEN)
    assert breaker.state == BreakerState.OPEN


# ---------------------------------------------------------------------------
# Property-based test
# ---------------------------------------------------------------------------


@settings(max_examples=200, deadline=None)
@given(
    failures=st.integers(min_value=0, max_value=10),
    threshold=st.integers(min_value=1, max_value=10),
)
def test_fail_opens_iff_failures_reach_threshold(failures: int, threshold: int) -> None:
    """GIVEN a CLOSED breaker and random failures/threshold
    WHEN I call fail with failures
    THEN the state is OPEN if and only if failures >= threshold.
    """
    breaker = DistributedBreaker(failure_threshold=threshold, timeout_secs=TIMEOUT)
    breaker.fail(failures)
    expected = BreakerState.OPEN if failures >= threshold else BreakerState.CLOSED
    assert breaker.state == expected
