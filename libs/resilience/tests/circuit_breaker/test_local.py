"""Tests for resilience.circuit_breaker.local.LocalCircuitBreaker.

Decision tables:

allow() while OPEN:
    _last_failure | elapsed vs timeout | expected
    --------------|--------------------|------------------
    None          | n/a                | -> HALF_OPEN
    float         | elapsed <  timeout | -> raise
    float         | elapsed == timeout | -> HALF_OPEN   (boundary)
    float         | elapsed >  timeout | -> HALF_OPEN

fail():
    failures arg | current state | count vs limit | expected
    -------------|---------------|----------------|------------------
    None         | CLOSED        | new < limit    | count increments, CLOSED
    None         | CLOSED        | new == limit   | count increments, OPEN, _last_failure set
    int          | CLOSED        | arg < limit    | count == arg, CLOSED
    int          | CLOSED        | arg == limit   | count == arg, OPEN
    any          | HALF_OPEN     | any            | OPEN

__call__:
    outcome                 | state after
    ------------------------|-----------------------------------------
    returns value           | CLOSED, _failures == 0
    raises tracked exc      | fail() applied, exc re-raised
    raises untracked exc    | state untouched, exc re-raised
"""

import time

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from resilience.circuit_breaker.base import BreakerState, CircuitOpen
from resilience.circuit_breaker.local import LocalCircuitBreaker

TIMEOUT = 60.0


@pytest.fixture
def breaker() -> LocalCircuitBreaker:
    return LocalCircuitBreaker(
        failure_threshold=3, timeout_secs=TIMEOUT, tracked_exceptions=(ConnectionError,)
    )


def test_new_breaker_starts_closed_and_empty(breaker: LocalCircuitBreaker) -> None:
    """GIVEN a new LocalCircuitBreaker
    WHEN I inspect it
    THEN state is CLOSED, failure count is 0, last_failure is None.
    """
    assert breaker.state == BreakerState.CLOSED
    assert breaker._failures == 0
    assert breaker._last_failure is None


def test_allow_returns_when_closed(breaker: LocalCircuitBreaker) -> None:
    """GIVEN the breaker is CLOSED
    WHEN I call allow
    THEN no exception is raised.
    """
    breaker.allow()


def test_allow_moves_open_to_half_open_when_last_failure_is_none(
    breaker: LocalCircuitBreaker,
) -> None:
    """GIVEN the breaker is OPEN and last_failure is None
    WHEN I call allow
    THEN the state becomes HALF_OPEN.
    """
    breaker.state = BreakerState.OPEN
    breaker._last_failure = None
    breaker.allow()
    assert breaker.state == BreakerState.HALF_OPEN


def test_allow_raises_when_cooldown_has_not_elapsed(breaker: LocalCircuitBreaker) -> None:
    """GIVEN the breaker is OPEN and elapsed is below timeout
    WHEN I call allow
    THEN CircuitOpen is raised and the state stays OPEN.
    """
    breaker.state = BreakerState.OPEN
    breaker._last_failure = time.monotonic() - (TIMEOUT - 1.0)
    with pytest.raises(CircuitOpen):
        breaker.allow()
    assert breaker.state == BreakerState.OPEN


def test_allow_moves_to_half_open_at_exact_timeout(breaker: LocalCircuitBreaker) -> None:
    """GIVEN the breaker is OPEN and elapsed equals timeout
    WHEN I call allow
    THEN the state becomes HALF_OPEN (boundary: mutation of >= to > must fail).
    """
    breaker.state = BreakerState.OPEN
    breaker._last_failure = time.monotonic() - TIMEOUT
    breaker.allow()
    assert breaker.state == BreakerState.HALF_OPEN


def test_fail_increments_when_no_count_given(breaker: LocalCircuitBreaker) -> None:
    """GIVEN a CLOSED breaker with zero failures
    WHEN I call fail with no argument
    THEN the count becomes 1 and the state stays CLOSED.
    """
    breaker.fail()
    assert breaker._failures == 1
    assert breaker.state == BreakerState.CLOSED


def test_fail_adopts_given_count(breaker: LocalCircuitBreaker) -> None:
    """GIVEN a CLOSED breaker with zero failures
    WHEN I call fail with 2
    THEN the count becomes 2 (not 3) and the state stays CLOSED.
    """
    breaker.fail(2)
    assert breaker._failures == 2
    assert breaker.state == BreakerState.CLOSED


def test_fail_at_exact_threshold_opens_and_records_timestamp(
    breaker: LocalCircuitBreaker,
) -> None:
    """GIVEN a CLOSED breaker
    WHEN I call fail with count equal to the threshold
    THEN the state becomes OPEN and last_failure is set (boundary test).
    """
    breaker.fail(3)
    assert breaker.state == BreakerState.OPEN
    assert breaker._last_failure is not None


def test_fail_in_half_open_opens_below_threshold(breaker: LocalCircuitBreaker) -> None:
    """GIVEN the breaker is HALF_OPEN
    WHEN I call fail with count below the threshold
    THEN the state becomes OPEN because a failed trial always opens.
    """
    breaker.state = BreakerState.HALF_OPEN
    breaker.fail(0)
    assert breaker.state == BreakerState.OPEN


def test_reset_clears_all_fields(breaker: LocalCircuitBreaker) -> None:
    """GIVEN an OPEN breaker with recorded failures
    WHEN I call reset
    THEN state is CLOSED, count is 0, last_failure is None.
    """
    breaker.fail(5)
    breaker.reset()
    assert breaker.state == BreakerState.CLOSED
    assert breaker._failures == 0
    assert breaker._last_failure is None


def test_call_returns_wrapped_value_and_resets(breaker: LocalCircuitBreaker) -> None:
    """GIVEN a CLOSED breaker
    WHEN I call a decorated function that returns 42
    THEN the call returns 42, state is CLOSED, and count is 0.
    """

    @breaker
    def ok() -> int:
        return 42

    assert ok() == 42
    assert breaker.state == BreakerState.CLOSED
    assert breaker._failures == 0


def test_call_records_failure_and_reraises_tracked(breaker: LocalCircuitBreaker) -> None:
    """GIVEN a CLOSED breaker
    WHEN I call a decorated function that raises ConnectionError
    THEN the exception is re-raised and the count increments.
    """

    @breaker
    def boom() -> None:
        raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        boom()
    assert breaker._failures == 1


def test_call_passes_through_untracked_exception(
    breaker: LocalCircuitBreaker,
) -> None:
    """GIVEN a CLOSED breaker
    WHEN I call a decorated function that raises ValueError (not tracked)
    THEN the exception is re-raised and the count stays 0.
    """

    @breaker
    def boom() -> None:
        raise ValueError("bad input")

    with pytest.raises(ValueError):
        boom()
    assert breaker._failures == 0


def test_call_raises_circuit_open_when_already_open(
    breaker: LocalCircuitBreaker,
) -> None:
    """GIVEN an OPEN breaker inside the cooldown window
    WHEN I call a decorated function
    THEN CircuitOpen is raised and the function body does not run.
    """
    breaker.state = BreakerState.OPEN
    breaker._last_failure = time.monotonic()
    called: list[int] = []

    @breaker
    def ok() -> None:
        called.append(1)

    with pytest.raises(CircuitOpen):
        ok()
    assert called == []


# ---------------------------------------------------------------------------
# Property-based tests
# ---------------------------------------------------------------------------


@settings(max_examples=200, deadline=None)
@given(
    calls=st.integers(min_value=0, max_value=10),
    threshold=st.integers(min_value=1, max_value=10),
)
def test_repeated_failures_trip_iff_count_reaches_threshold(calls: int, threshold: int) -> None:
    """GIVEN a CLOSED breaker and random call/threshold values
    WHEN I call fail the given number of times
    THEN the breaker is OPEN if and only if calls >= threshold.
    """
    breaker = LocalCircuitBreaker(failure_threshold=threshold, timeout_secs=TIMEOUT)
    for _ in range(calls):
        breaker.fail()
    expected = BreakerState.OPEN if calls >= threshold else BreakerState.CLOSED
    assert breaker.state == expected


@settings(max_examples=100, deadline=None)
@given(value=st.integers())
def test_success_resets_count_after_partial_failures(value: int) -> None:
    """GIVEN a breaker that has recorded two failures
    WHEN I call a decorated function that succeeds
    THEN the count is 0 and the wrapped function's value is returned.
    """
    breaker = LocalCircuitBreaker(failure_threshold=5, timeout_secs=TIMEOUT)
    breaker.fail()
    breaker.fail()
    assert breaker._failures == 2

    @breaker
    def ok() -> int:
        return value

    assert ok() == value
    assert breaker._failures == 0
