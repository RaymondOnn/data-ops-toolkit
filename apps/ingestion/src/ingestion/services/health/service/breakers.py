"""App wiring for circuit breakers.

Lives in the app (ingestion/services/health/monitor/breakers.py) because it knows which
exceptions count as service failures and which policies each service gets. All the
generic logic is in resilience.circuit_breaker.

Every process that guards service calls (the driver and each Ray worker) calls
configure_service_breakers(snapshot_dir) once at startup; after that, get_service_breakers() works anywhere.
"""

import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from clients.base import ClientCantConnect
from niquests.exceptions import ConnectionError as NiquestsConnectionError
from niquests.exceptions import Timeout as NiquestsTimeout
from resilience.circuit_breaker import (
    Admission,
    BreakerPolicy,
    BreakerRecord,
    BreakerStore,
    CircuitBreaker,
    MemoryBreakerStore,
)

try:
    import ray
except ImportError:  # pragma: no cover
    ray = None

TRACKED_EXCEPTIONS = (
    ClientCantConnect,
    ConnectionError,
    TimeoutError,
    NiquestsConnectionError,
    NiquestsTimeout,
)
DEFAULT_POLICY = BreakerPolicy(failure_threshold=3, cooldown_secs=300)
SERVICE_POLICIES: dict[str, BreakerPolicy] = {}  # per-service overrides, keyed by service name
RAY_ACTOR_NAME = "service_breakers"


class RayBreakerStore:
    """Client for a MemoryBreakerStore running as a Ray actor."""

    def __init__(self, actor: object) -> None:
        self._actor = actor

    def _call(self, method: str, *args: object) -> Any:
        assert ray is not None
        return ray.get(getattr(self._actor, method).remote(*args))

    def get(self, name: str) -> BreakerRecord:
        return self._call("get", name)

    def admit(self, name: str, policy: BreakerPolicy) -> Admission:
        return self._call("admit", name, policy)

    def record_success(self, name: str) -> BreakerRecord:
        return self._call("record_success", name)

    def record_failure(self, name: str, policy: BreakerPolicy) -> BreakerRecord:
        return self._call("record_failure", name, policy)

    def reset(self, name: str) -> BreakerRecord:
        return self._call("reset", name)


def create_breaker_store(snapshot_dir: Path) -> BreakerStore:
    """Shared Ray-actor store inside a Ray cluster, plain in-memory store otherwise."""
    if ray is None or not ray.is_initialized():
        return MemoryBreakerStore(snapshot_dir)
    actor = (
        ray.remote(MemoryBreakerStore)
        .options(name=RAY_ACTOR_NAME, get_if_exists=True, lifetime="detached")
        .remote(snapshot_dir=snapshot_dir)
    )
    return RayBreakerStore(actor)


# One store handle per (process, snapshot_dir). The in-memory fallback must be a single
# instance per process or its copies would diverge.
_stores: dict[Path, BreakerStore] = {}
_lock = threading.Lock()


def get_breaker_store(snapshot_dir: str | Path) -> BreakerStore:
    key = Path(snapshot_dir)
    with _lock:
        if key not in _stores:
            _stores[key] = create_breaker_store(key)
        return _stores[key]


class ServiceBreakerRegistry:
    """One CircuitBreaker per service name, created on first use."""

    def __init__(
        self,
        store: BreakerStore,
        *,
        default_policy: BreakerPolicy = DEFAULT_POLICY,
        policies: Mapping[str, BreakerPolicy] | None = None,
    ) -> None:
        self._store = store
        self._default = default_policy
        self._policies = {name.lower(): p for name, p in (policies or {}).items()}
        self._breakers: dict[str, CircuitBreaker] = {}
        self._lock = threading.Lock()

    def get_breaker(self, name: str) -> CircuitBreaker:
        key = name.lower()
        with self._lock:
            if key not in self._breakers:
                self._breakers[key] = CircuitBreaker(
                    key,
                    self._policies.get(key, self._default),
                    store=self._store,
                    tracked_exceptions=TRACKED_EXCEPTIONS,
                )
            return self._breakers[key]

    def reset_breaker(self, name: str) -> None:
        """Force a service's circuit CLOSED (e.g. after an out-of-band health probe passes)."""
        self._store.reset(name.lower())


class _Current:
    """The process-wide registry. A holder avoids `global` reassignment."""

    snapshot_dir: Path | None = None
    registry: ServiceBreakerRegistry | None = None


_current = _Current()
_lock = threading.Lock()


def configure_service_breakers(snapshot_dir: str | Path) -> ServiceBreakerRegistry:
    """Join the shared health registry. Call once per process; repeat calls are no-ops.

    Inside Ray this attaches to the cluster-wide health actor; otherwise it uses a
    private in-memory store. Call it after ray.init(), or the process gets the private
    store and won't see the cluster's state.
    """
    path = Path(snapshot_dir)
    with _lock:
        if _current.registry is None:
            _current.snapshot_dir = path
            _current.registry = ServiceBreakerRegistry(
                get_breaker_store(path), policies=SERVICE_POLICIES
            )
        elif _current.snapshot_dir != path:
            raise ValueError(f"Health already configured for {_current.snapshot_dir}, not {path}")
        return _current.registry


def get_service_breakers() -> ServiceBreakerRegistry:
    if _current.registry is None:
        raise RuntimeError(
            "Health not configured: call configure_service_breakers(snapshot_dir) at startup"
        )
    return _current.registry


def reset_for_testing() -> None:
    with _lock:
        _current.snapshot_dir = None
        _current.registry = None
        _stores.clear()
