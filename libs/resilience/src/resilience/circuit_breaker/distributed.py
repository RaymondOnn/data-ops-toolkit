import time

from .base import BreakerState, CircuitOpen


class DistributedBreaker:
    """Driven by a shared store. No counter, no timestamp. Wall clock vs store's opened_at."""

    def __init__(self, failure_threshold=3, timeout_secs=60.0, tracked_exceptions=(Exception,)):
        self.failure_limit = failure_threshold
        self.timeout = timeout_secs
        self.tracked_exceptions = tracked_exceptions
        self.state = BreakerState.CLOSED

    def allow(self, opened_at: float | None = None) -> None:
        if self.state != BreakerState.OPEN:
            return
        if opened_at is None:
            self.state = BreakerState.HALF_OPEN
            return
        elapsed = time.time() - opened_at  # epoch from store vs local wall clock
        if elapsed >= self.timeout:
            self.state = BreakerState.HALF_OPEN
        else:
            raise CircuitOpen(f"Circuit open, retry in {int(self.timeout - elapsed)}s")

    def fail(self, failures: int | None = None) -> None:
        if failures is None:
            raise ValueError("DistributedBreaker.fail() requires the shared failure count")
        if self.state == BreakerState.HALF_OPEN or failures >= self.failure_limit:
            self.state = BreakerState.OPEN

    def reset(self) -> None:
        self.state = BreakerState.CLOSED

    def sync_state(self, state: BreakerState) -> None:
        self.state = state
