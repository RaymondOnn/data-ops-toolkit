"""Tests for resilience.circuit_breaker.base.

Covers: BreakerState enum members, CircuitBreaker protocol shape,
SlaveCircuitBreaker protocol extension, CircuitOpen exception.
"""

from resilience.circuit_breaker.base import (
    BreakerState,
    CircuitBreaker,
    CircuitOpen,
    SlaveCircuitBreaker,
)


class _MinimalBreaker:
    """Minimal object satisfying the CircuitBreaker protocol."""

    tracked_exceptions: tuple[type[Exception], ...] = (Exception,)

    def allow(self, opened_at: float | None = None) -> None:
        return None

    def fail(self, failures: int | None = None) -> None:
        return None

    def reset(self) -> None:
        return None


class _MinimalSlaveBreaker(_MinimalBreaker):
    def sync_state(self, state: BreakerState) -> None:
        return None


def test_breaker_state_values_are_the_documented_strings() -> None:
    """GIVEN the BreakerState enum
    WHEN I read each member's value
    THEN the values equal the strings stored in health snapshots.
    """
    assert BreakerState.CLOSED.value == "CLOSED"
    assert BreakerState.OPEN.value == "OPEN"
    assert BreakerState.HALF_OPEN.value == "HALF_OPEN"


def test_breaker_state_is_a_str_enum() -> None:
    """GIVEN a BreakerState member
    WHEN I compare it to a plain string
    THEN the comparison succeeds because BreakerState inherits from str.
    """
    assert BreakerState.OPEN == "OPEN"
    assert isinstance(BreakerState.OPEN, str)


def test_circuit_open_is_an_exception() -> None:
    """GIVEN the CircuitOpen class
    WHEN I raise and catch it
    THEN it behaves as a normal Exception subclass.
    """
    try:
        raise CircuitOpen("open")
    except CircuitOpen as exc:
        assert str(exc) == "open"


def test_minimal_breaker_satisfies_protocol() -> None:
    """GIVEN an object with allow/fail/reset and tracked_exceptions
    WHEN I check it against the CircuitBreaker protocol
    THEN the runtime check reports True.
    """
    assert isinstance(_MinimalBreaker(), CircuitBreaker)


def test_object_missing_method_does_not_satisfy_protocol() -> None:
    """GIVEN an object missing the reset method
    WHEN I check it against the CircuitBreaker protocol
    THEN the runtime check reports False.
    """

    class _Broken:
        tracked_exceptions = (Exception,)

        def allow(self, opened_at=None): ...
        def fail(self, failures=None): ...

    assert not isinstance(_Broken(), CircuitBreaker)


def test_minimal_slave_breaker_satisfies_slave_protocol() -> None:
    """GIVEN an object with sync_state in addition to the base methods
    WHEN I check it against SlaveCircuitBreaker
    THEN the runtime check reports True.
    """
    assert isinstance(_MinimalSlaveBreaker(), SlaveCircuitBreaker)


def test_base_breaker_does_not_satisfy_slave_protocol() -> None:
    """GIVEN an object without sync_state
    WHEN I check it against SlaveCircuitBreaker
    THEN the runtime check reports False.
    """
    assert not isinstance(_MinimalBreaker(), SlaveCircuitBreaker)
