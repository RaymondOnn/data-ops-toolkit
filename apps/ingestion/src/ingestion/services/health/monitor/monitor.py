# monitor.py
"""ServiceMonitor: shared health-state coordination across Ray workers.

One ServiceMonitor exists per worker process. It is created by the first call
to get_service_monitor() and reused on subsequent calls. Collaborators
(backend, clock) are injected at construction so tests supply fakes without
monkeypatch.
"""

import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from loguru import logger
from resilience.circuit_breaker.base import BreakerState

from .backend import MemoryHealthStore, RayHealthStore

try:
    import ray
except ImportError:  # pragma: no cover
    ray = None

LOG = logger
RAY_ACTOR_NAME = "service_monitor"

Clock = Callable[[], float]
Backend = MemoryHealthStore | RayHealthStore

if ray is not None:
    RayHealthActor: Any = ray.remote(MemoryHealthStore)
else:  # pragma: no cover
    RayHealthActor = None


class ServiceMonitor:
    """Per-process facade over a shared health store.

    One instance exists per worker process (see get_service_monitor()).
    """

    def __init__(
        self,
        backend: Backend,
        *,
        check_interval_secs: float = 2.0,
        clock: Clock | None = None,
    ) -> None:
        self._backend = backend
        self._check_interval_secs = check_interval_secs
        self._clock: Clock = clock or time.monotonic
        self._state_cache: dict[str, tuple[BreakerState, float]] = {}
        self._last_failures: dict[str, tuple[float | None, float]] = {}

    # ------------------------------------------------------------------
    # State accessors with TTL cache
    # ------------------------------------------------------------------

    def get_state(self, name: str) -> BreakerState:
        svc = name.lower()
        if self._check_interval_secs > 0:
            hit = self._state_cache.get(svc)
            if hit is not None and self._clock() < hit[1]:
                return hit[0]
        state = self._backend.get_state(svc)
        if self._check_interval_secs > 0:
            self._state_cache[svc] = (state, self._clock() + self._check_interval_secs)
        return state

    def set_state(self, name: str, state: BreakerState) -> None:
        svc = name.lower()
        self._backend.set_state(svc, state)
        if self._check_interval_secs > 0:
            now = self._clock()
            self._state_cache[svc] = (state, now + self._check_interval_secs)
            self._last_failures.pop(svc, None)

    def get_failures(self, name: str) -> int:
        return self._backend.get_failures(name.lower())

    def get_last_failure(self, name: str) -> float | None:
        svc = name.lower()
        if self._check_interval_secs > 0:
            hit = self._last_failures.get(svc)
            if hit is not None and self._clock() < hit[1]:
                return hit[0]
        value = self._backend.get_last_failure(svc)
        if self._check_interval_secs > 0:
            self._last_failures[svc] = (
                value,
                self._clock() + self._check_interval_secs,
            )
        return value

    def record_failure(self, name: str, debounce_seconds: float = 5.0) -> int:
        svc = name.lower()
        self._state_cache.pop(svc, None)
        return self._backend.record_failure(svc, debounce_seconds)

    def reset(self, name: str) -> None:
        svc = name.lower()
        self._backend.reset(svc)
        if self._check_interval_secs > 0:
            now = self._clock()
            self._state_cache[svc] = (
                BreakerState.CLOSED,
                now + self._check_interval_secs,
            )
            self._last_failures.pop(svc, None)


# ----------------------------------------------------------------------
# Per-process singleton
# ----------------------------------------------------------------------


class _MonitorHolder:
    """Holds the process singleton. A holder avoids `global` reassignment."""

    __slots__ = ("monitor",)

    def __init__(self) -> None:
        self.monitor: ServiceMonitor | None = None


_holder = _MonitorHolder()
_lock = threading.Lock()


def _build_backend(
    health_dir: Path,
    *,
    ray_module: Any = None,
    actor_cls: Any = None,
) -> Backend:
    """Return a shared store: Ray actor proxy in a cluster, in-memory otherwise."""
    r = ray_module if ray_module is not None else ray
    if r is None or not r.is_initialized():
        return MemoryHealthStore(health_dir)

    actor_cls = actor_cls if actor_cls is not None else RayHealthActor
    if actor_cls is None:
        raise RuntimeError("RayHealthActor unavailable — ray not importable")

    try:
        actor = r.get_actor(RAY_ACTOR_NAME)
    except ValueError:
        try:
            actor = actor_cls.options(
                name=RAY_ACTOR_NAME,
                lifetime="detached",
            ).remote(health_dir=Path(health_dir))
        except ValueError:
            actor = r.get_actor(RAY_ACTOR_NAME)
    return RayHealthStore(actor)


def get_service_monitor(
    health_dir: str | Path | None = None,
    *,
    backend: Backend | None = None,
    actor: Any = None,
    check_interval_secs: float = 2.0,
    clock: Clock | None = None,
) -> ServiceMonitor:
    """Return the process ServiceMonitor.

    First call creates the monitor; it must pass one of health_dir, backend,
    or actor. Later calls return the existing instance and ignore all
    arguments.
    """
    with _lock:
        if _holder.monitor is not None:
            return _holder.monitor
        if backend is None:
            if actor is not None:
                backend = RayHealthStore(actor)
            elif health_dir is not None:
                backend = _build_backend(Path(health_dir))
            else:
                raise ValueError(
                    "get_service_monitor() needs health_dir, backend, or actor on first call"
                )
        _holder.monitor = ServiceMonitor(
            backend,
            check_interval_secs=check_interval_secs,
            clock=clock,
        )
        return _holder.monitor


def reset_for_testing() -> None:
    """Clear the process singleton. For tests only."""
    with _lock:
        _holder.monitor = None
