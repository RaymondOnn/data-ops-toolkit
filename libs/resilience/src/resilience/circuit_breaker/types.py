"""Circuit breaker pattern to prevent cascading failures."""

import functools
import time
from collections.abc import Callable
from enum import StrEnum


class CircuitOpen(Exception):
    """Raised when the circuit breaker is open."""


class BreakerState(StrEnum):
    """Circuit breaker states."""

    CLOSED = "CLOSED"  # Normal operation
    OPEN = "OPEN"  # Failing, requests blocked
    HALF_OPEN = "HALF_OPEN"  # Testing recovery


class CircuitBreaker:
    """Prevents repeated calls to failing services.

    Args:
        failure_threshold: The number of failures before the circuit opens.
        timeout_secs: The time in seconds to wait before closing the circuit.
        tracked_exceptions: The exceptions to track.
    """

    def __init__(
        self,
        failure_threshold: int = 3,
        timeout_secs: float = 60,
        tracked_exceptions: tuple[type[Exception], ...] = (Exception,),
    ):
        self.failure_limit = failure_threshold
        self.timeout = timeout_secs
        self.tracked_exceptions = tracked_exceptions

        self.state = BreakerState.CLOSED
        self.failures = 0
        self.last_failure: float | None = None

    def __call__(self, func: Callable) -> Callable:
        """Decorator for circuit-protected functions."""

        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            self.check_before_call()

            try:
                result = func(*args, **kwargs)
            except self.tracked_exceptions:
                self.fail()
                raise
            self.succeed()
            return result

        return wrapper

    def check_before_call(self) -> None:
        """Raise exception if circuit is open."""
        if self.state != BreakerState.OPEN:
            return

        elapsed = time.monotonic() - (self.last_failure or 0)
        if elapsed >= self.timeout:
            self.state = BreakerState.HALF_OPEN
        else:
            remaining = int(self.timeout - elapsed)
            raise CircuitOpen(f"Circuit open, retry in {remaining}s")

    def succeed(self) -> None:
        """Reset to CLOSED after a successful call."""
        self.state = BreakerState.CLOSED
        self.failures = 0
        self.last_failure = None

    def fail(self) -> None:
        """Increment the failure count, then open if the threshold is reached."""
        self.failures += 1
        self._trip_if_needed()

    def reset(self) -> None:
        """Force back to CLOSED (operator action)."""
        self.succeed()

    # --- distributed use: the store owns the counter ------------------

    def evaluate(self) -> None:
        """Decide whether to open using the current count — no increment.

        Call after sync() with the cluster-wide count from the store.
        """
        if self.state != BreakerState.OPEN:
            self._trip_if_needed()

    def sync(
        self,
        state: BreakerState,
        failures: int,
        last_failure: float | None = None,
    ) -> None:
        """Adopt state computed elsewhere (persisted or shared by a peer).

        last_failure must be in this breaker's clock units.
        """
        self.state = state
        self.failures = failures
        self.last_failure = last_failure

    def _trip_if_needed(self) -> None:
        if self.state == BreakerState.HALF_OPEN or self.failures >= self.failure_limit:
            self.state = BreakerState.OPEN
            self.last_failure = self._clock()
