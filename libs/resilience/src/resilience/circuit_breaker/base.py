from enum import StrEnum
from typing import Protocol, runtime_checkable


class CircuitOpen(Exception):
    """Raised when the circuit breaker is open."""


class BreakerState(StrEnum):
    """Circuit breaker states."""

    CLOSED = "CLOSED"  # Normal operation
    OPEN = "OPEN"  # Failing, requests blocked
    HALF_OPEN = "HALF_OPEN"  # Testing recovery


@runtime_checkable
class CircuitBreaker(Protocol):
    """The surface both breakers expose. Decorators target this."""

    tracked_exceptions: tuple[type[Exception], ...]

    def allow(self, opened_at: float | None = None) -> None:
        """Raise CircuitOpen if still in cooldown; transition OPEN -> HALF_OPEN after timeout."""
        ...

    def fail(self, failures: int | None = None) -> None:
        """Record a failure. Local: increments its own counter. Distributed: uses the given count."""
        ...

    def reset(self) -> None:
        """Return the breaker to CLOSED."""
        ...


@runtime_checkable
class SlaveCircuitBreaker(CircuitBreaker, Protocol):
    """Adds the shared-state hooks the monitor decorator needs."""

    def sync_state(self, state: BreakerState) -> None: ...
