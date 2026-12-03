import functools
import time

from .base import BreakerState, CircuitOpen


class LocalCircuitBreaker:
    """Standalone. Owns its counter and timestamp. Monotonic clock."""

    def __init__(self, failure_threshold=3, timeout_secs=60.0, tracked_exceptions=(Exception,)):
        self.failure_limit = failure_threshold
        self.timeout = timeout_secs
        self.tracked_exceptions = tracked_exceptions
        self.state = BreakerState.CLOSED
        self._failures = 0
        self._last_failure: float | None = None

    def allow(self, opened_at: float | None = None) -> None:
        if self.state != BreakerState.OPEN:
            return
        if self._last_failure is None or time.monotonic() - self._last_failure >= self.timeout:
            self.state = BreakerState.HALF_OPEN
        else:
            raise CircuitOpen("Circuit open")

    def fail(self, failures: int | None = None) -> None:
        self._failures = (self._failures + 1) if failures is None else failures
        if self.state == BreakerState.HALF_OPEN or self._failures >= self.failure_limit:
            self.state = BreakerState.OPEN
            self._last_failure = time.monotonic()

    def reset(self) -> None:
        self._failures = 0
        self._last_failure = None
        self.state = BreakerState.CLOSED

    def __call__(self, func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            self.allow()
            try:
                result = func(*args, **kwargs)
            except self.tracked_exceptions:
                self.fail()
                raise
            self.reset()
            return result

        return wrapper
