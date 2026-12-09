"""CircuitBreaker: guards calls to one service, using health shared through a store."""

import functools
import math
import time
from collections.abc import Callable
from typing import Any

from loguru import logger

from .base import BreakerState, CircuitOpen
from .state import Admission, BreakerPolicy, BreakerRecord
from .store import BreakerStore, MemoryBreakerStore


class CircuitBreaker:
    """Guards one named target. Local and distributed use are the same class:

    - Local (one target): omit `store`; the breaker keeps its own in-memory health.
    - Distributed (many targets): share one store; use one breaker per target name
      (see ServiceBreakerRegistry in breakers.py).

    Healthy fast path: a CLOSED reading is trusted for `cache_ttl_secs`, so normal
    traffic makes no store (i.e. no Ray) calls. Other workers' changes therefore reach
    this one within that window. Set it to 0 to ask the store on every call.

    If the store is unreachable the breaker fails open: it logs and lets calls through,
    because a broken health tracker should not take the service down with it.
    """

    def __init__(
        self,
        name: str,
        policy: BreakerPolicy | None = None,
        *,
        store: BreakerStore | None = None,
        tracked_exceptions: tuple[type[Exception], ...] = (Exception,),
        cache_ttl_secs: float = 2.0,
        clock: Callable[[], float] = time.monotonic,  # only expires the cache
    ) -> None:
        self.name = name
        self.policy = policy or BreakerPolicy()
        self.tracked_exceptions = tracked_exceptions
        self._store = MemoryBreakerStore() if store is None else store
        self._ttl = cache_ttl_secs
        self._clock = clock
        self._cached: tuple[BreakerRecord, float] | None = None  # (CLOSED health, expires_at)

    def call(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        report_success = self._admit()
        try:
            result = fn(*args, **kwargs)
        except self.tracked_exceptions:
            self._record(self._store_call(self._store.record_failure, self.policy))
            raise
        if report_success:
            self._record(self._store_call(self._store.record_success))
        return result

    def __call__(self, fn: Callable[..., Any]) -> Callable[..., Any]:
        """Use the breaker itself as a decorator."""

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return self.call(fn, *args, **kwargs)

        return wrapper

    def _admit(self) -> bool:
        """Raise CircuitOpen if rejected. Returns whether a success must be reported
        (only needed when it would reset a failure streak or close the circuit)."""
        cached = self._cached
        if cached is not None and self._clock() < cached[1]:
            return cached[0].failures > 0
        admission: Admission | None = self._store_call(self._store.admit, self.policy)
        if admission is None:
            return False  # store down: fail open
        if admission.retry_after is not None:
            self._cached = None
            raise CircuitOpen(
                f"{self.name}: circuit open, retry in {math.ceil(admission.retry_after)}s"
            )
        self._record(admission.health)
        health = admission.health
        return health.state is not BreakerState.CLOSED or health.failures > 0

    def _record(self, health: BreakerRecord | None) -> None:
        if health is None or health.state is not BreakerState.CLOSED:
            self._cached = None
        else:
            self._cached = (health, self._clock() + self._ttl)

    def _store_call(self, op: Callable[..., Any], *args: Any) -> Any:
        try:
            return op(self.name, *args)
        except Exception:
            logger.exception("Health store unavailable; failing open.", service=self.name)
            return None
