"""Tests for ServiceMonitor.

Every test injects a MemoryHealthStore, a FakeClock, and (where needed) a
pre-built ServiceMonitor. The singleton is cleared with reset_for_testing().
No monkeypatch.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ingestion.services.health.monitor.backend import MemoryHealthStore
from ingestion.services.health.monitor.monitor import (
    ServiceMonitor,
    get_service_monitor,
    reset_for_testing,
)
from resilience.circuit_breaker.base import BreakerState


class FakeClock:
    """Deterministic monotonic clock."""

    def __init__(self, start: float = 0.0) -> None:
        self._now = start

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    """Clear the monitor singleton between tests."""
    reset_for_testing()
    yield
    reset_for_testing()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(start=100.0)


@pytest.fixture
def store(tmp_path: Path, clock: FakeClock) -> MemoryHealthStore:
    return MemoryHealthStore(tmp_path, clock=clock)


@pytest.fixture
def monitor(store: MemoryHealthStore, clock: FakeClock) -> ServiceMonitor:
    return get_service_monitor(backend=store, check_interval_secs=0.0, clock=clock)


# ---------------------------------------------------------------------------
# Construction / accessor
# ---------------------------------------------------------------------------


def test_get_service_monitor_requires_setup_arguments() -> None:
    """GIVEN no arguments
    WHEN I call get_service_monitor with nothing
    THEN ValueError is raised.
    """
    with pytest.raises(ValueError, match="health_dir, backend, or actor"):
        get_service_monitor()


def test_get_service_monitor_returns_same_instance(
    store: MemoryHealthStore, clock: FakeClock
) -> None:
    """GIVEN a configured monitor
    WHEN I call get_service_monitor again with no arguments
    THEN the same instance is returned.
    """
    first = get_service_monitor(backend=store, clock=clock)
    second = get_service_monitor()
    assert first is second


def test_first_call_arguments_are_ignored_after_setup(
    store: MemoryHealthStore, clock: FakeClock
) -> None:
    """GIVEN a configured monitor
    WHEN I call get_service_monitor again with a different backend
    THEN the original backend is kept.
    """
    first = get_service_monitor(backend=store, clock=clock)
    other = MemoryHealthStore(health_dir=None)
    second = get_service_monitor(backend=other)
    assert first is second
    assert first._backend is store


# ---------------------------------------------------------------------------
# Delegation and caching
# ---------------------------------------------------------------------------


def test_set_state_then_get_state(monitor: ServiceMonitor) -> None:
    """GIVEN a configured monitor
    WHEN I set clickhouse OPEN and read it back
    THEN the state is OPEN.
    """
    monitor.set_state("clickhouse", BreakerState.OPEN)
    assert monitor.get_state("clickhouse") == BreakerState.OPEN


def test_get_state_returns_cached_value_within_interval(
    store: MemoryHealthStore, clock: FakeClock
) -> None:
    """GIVEN a 100 second cache interval
    WHEN I read the state, mutate the backend directly, and read again
    THEN the second read returns the cached value.
    """
    mon = get_service_monitor(backend=store, check_interval_secs=100.0, clock=clock)
    store.set_state("clickhouse", BreakerState.CLOSED)
    assert mon.get_state("clickhouse") == BreakerState.CLOSED
    store.set_state("clickhouse", BreakerState.OPEN)
    assert mon.get_state("clickhouse") == BreakerState.CLOSED


def test_get_state_returns_fresh_value_after_expiry(
    store: MemoryHealthStore, clock: FakeClock
) -> None:
    """GIVEN a 1 second cache interval
    WHEN I read, advance the clock past the interval, mutate the backend, and read again
    THEN the second read returns the new value.
    """
    mon = get_service_monitor(backend=store, check_interval_secs=1.0, clock=clock)
    store.set_state("clickhouse", BreakerState.CLOSED)
    mon.get_state("clickhouse")
    store.set_state("clickhouse", BreakerState.OPEN)
    clock.advance(2.0)
    assert mon.get_state("clickhouse") == BreakerState.OPEN


def test_set_state_updates_cache_and_clears_last_failure(
    store: MemoryHealthStore, clock: FakeClock
) -> None:
    """GIVEN a 100 second cache interval
    WHEN I call set_state(OPEN)
    THEN the state cache holds OPEN and the opened_at cache is empty.
    """
    mon = get_service_monitor(backend=store, check_interval_secs=100.0, clock=clock)
    mon.set_state("clickhouse", BreakerState.OPEN)
    assert mon._state_cache["clickhouse"][0] == BreakerState.OPEN
    assert "clickhouse" not in mon._last_failures


def test_record_failure_invalidates_state_cache(store: MemoryHealthStore, clock: FakeClock) -> None:
    """GIVEN a cached state
    WHEN I record a failure
    THEN the state cache for that service is empty.
    """
    mon = get_service_monitor(backend=store, check_interval_secs=100.0, clock=clock)
    mon.get_state("clickhouse")
    mon.record_failure("clickhouse")
    assert "clickhouse" not in mon._state_cache


def test_reset_clears_backend_and_cache(store: MemoryHealthStore, clock: FakeClock) -> None:
    """GIVEN an OPEN service
    WHEN I call reset
    THEN the backend state is CLOSED and the cache holds CLOSED.
    """
    mon = get_service_monitor(backend=store, check_interval_secs=100.0, clock=clock)
    mon.set_state("clickhouse", BreakerState.OPEN)
    mon.reset("clickhouse")
    assert store.get_state("clickhouse") == BreakerState.CLOSED
    assert mon._state_cache["clickhouse"][0] == BreakerState.CLOSED


def test_get_failures_returns_backend_count(monitor: ServiceMonitor) -> None:
    """GIVEN three recorded failures
    WHEN I call get_failures
    THEN the result is 3.
    """
    for _ in range(3):
        monitor.record_failure("clickhouse", debounce_seconds=0.0)
    assert monitor.get_failures("clickhouse") == 3


# ---------------------------------------------------------------------------
# probe
# ---------------------------------------------------------------------------


def test_probe_resets_on_success(monitor: ServiceMonitor) -> None:
    """GIVEN an OPEN service
    WHEN probe is called with a function returning True
    THEN probe returns True and the state becomes CLOSED.
    """
    monitor.set_state("clickhouse", BreakerState.OPEN)
    assert monitor.probe("clickhouse", lambda: True) is True
    assert monitor.get_state("clickhouse") == BreakerState.CLOSED


def test_probe_returns_false_when_probe_raises_oserror(
    monitor: ServiceMonitor,
) -> None:
    """GIVEN an OPEN service
    WHEN probe_fn raises OSError
    THEN probe returns False and the state stays OPEN.
    """
    monitor.set_state("clickhouse", BreakerState.OPEN)

    def boom() -> bool:
        raise OSError("down")

    assert monitor.probe("clickhouse", boom) is False
    assert monitor.get_state("clickhouse") == BreakerState.OPEN


def test_probe_returns_false_when_probe_returns_false(
    monitor: ServiceMonitor,
) -> None:
    """GIVEN an OPEN service
    WHEN probe_fn returns False
    THEN probe returns False and the state stays OPEN.
    """
    monitor.set_state("clickhouse", BreakerState.OPEN)
    assert monitor.probe("clickhouse", lambda: False) is False
    assert monitor.get_state("clickhouse") == BreakerState.OPEN


# ---------------------------------------------------------------------------
# Property tests
# ---------------------------------------------------------------------------


@settings(max_examples=50, deadline=None)
@given(
    name=st.text(
        min_size=1,
        max_size=15,
        alphabet=st.characters(whitelist_categories=("L", "N")),
    ),
    failures=st.integers(min_value=0, max_value=5),
)
def test_record_failure_returns_monotonic_counts(
    tmp_path_factory, name: str, failures: int
) -> None:
    """GIVEN a monitor and a failure count
    WHEN I record failures without debounce
    THEN each returned count is greater than the previous one and the final
    value equals the number of failures.
    """
    reset_for_testing()
    clock = FakeClock(0.0)
    store = MemoryHealthStore(tmp_path_factory.mktemp("mon"), clock=clock)
    mon = get_service_monitor(backend=store, check_interval_secs=0.0, clock=clock)
    previous = 0
    for _ in range(failures):
        current = mon.record_failure(name, debounce_seconds=0.0)
        assert current > previous
        previous = current
    assert mon.get_failures(name) == failures
    reset_for_testing()
