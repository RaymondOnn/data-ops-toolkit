"""Tests for MemoryHealthStore.

All tests inject a FakeClock and a tmp_path. No monkeypatch.
"""

import json
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ingestion.services.health.monitor import backend as backend_mod
from ingestion.services.health.monitor.backend import MemoryHealthStore, RayHealthStore
from resilience.circuit_breaker.base import BreakerState


class FakeClock:
    """Deterministic monotonic-style clock."""

    def __init__(self, start: float = 0.0) -> None:
        self._now = start

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(start=1_000.0)


@pytest.fixture
def store(tmp_path: Path, clock: FakeClock) -> MemoryHealthStore:
    return MemoryHealthStore(health_dir=tmp_path, clock=clock)


# ---------------------------------------------------------------------------
# Basic state
# ---------------------------------------------------------------------------


def test_unknown_service_reads_as_closed(store: MemoryHealthStore) -> None:
    """GIVEN an empty store
    WHEN I read an unknown service
    THEN the state is CLOSED.
    """
    assert store.get_state("anything") == BreakerState.CLOSED


def test_state_lookup_is_case_insensitive(store: MemoryHealthStore) -> None:
    """GIVEN the store holds CLICKHOUSE as OPEN
    WHEN I query with lower, mixed, and upper case
    THEN all three return OPEN.
    """
    store.set_state("CLICKHOUSE", BreakerState.OPEN)
    assert store.get_state("clickhouse") == BreakerState.OPEN
    assert store.get_state("ClickHouse") == BreakerState.OPEN
    assert store.get_state("CLICKHOUSE") == BreakerState.OPEN


# ---------------------------------------------------------------------------
# Snapshot persistence
# ---------------------------------------------------------------------------


def test_set_state_open_writes_snapshot(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a store with a directory
    WHEN I set clickhouse to OPEN
    THEN a clickhouse.json exists with service, state, opened_at, failures.
    """
    store = MemoryHealthStore(tmp_path, clock=clock)
    store.set_state("clickhouse", BreakerState.OPEN)
    payload = json.loads((tmp_path / "clickhouse.json").read_text(encoding="utf-8"))
    assert payload["service"] == "clickhouse"
    assert payload["state"] == "OPEN"
    assert payload["opened_at"] == clock()
    assert payload["failures"] == 0


def test_set_state_closed_removes_snapshot(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a store with an OPEN snapshot
    WHEN I set the state to CLOSED
    THEN the snapshot file is removed.
    """
    store = MemoryHealthStore(tmp_path, clock=clock)
    store.set_state("clickhouse", BreakerState.OPEN)
    store.set_state("clickhouse", BreakerState.CLOSED)
    assert not (tmp_path / "clickhouse.json").exists()


def test_hydrate_restores_open_snapshot(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a directory with an OPEN snapshot written at t=1700
    WHEN I build a new store on the same directory
    THEN the service reads OPEN with the persisted opened_at and failure count.
    """
    payload = {
        "service": "clickhouse",
        "state": "OPEN",
        "opened_at": 1_700_000_000.0,
        "failures": 4,
    }
    (tmp_path / "clickhouse.json").write_text(json.dumps(payload), encoding="utf-8")
    store = MemoryHealthStore(tmp_path, clock=clock)
    assert store.get_state("clickhouse") == BreakerState.OPEN
    assert store.get_failures("clickhouse") == 4
    assert store.get_last_failure("clickhouse") == 1_700_000_000.0


def test_hydrate_skips_tmp_files(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a directory containing only a .json.tmp file
    WHEN I build a store
    THEN the service reads CLOSED (the tmp file is ignored).
    """
    (tmp_path / "clickhouse.json.tmp").write_text(
        json.dumps({"service": "clickhouse", "state": "OPEN", "failures": 9}),
        encoding="utf-8",
    )
    store = MemoryHealthStore(tmp_path, clock=clock)
    assert store.get_state("clickhouse") == BreakerState.CLOSED


def test_hydrate_ignores_corrupt_snapshot(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a corrupt JSON snapshot
    WHEN I build a store
    THEN construction succeeds and the service reads CLOSED.
    """
    (tmp_path / "clickhouse.json").write_text("not-json", encoding="utf-8")
    store = MemoryHealthStore(tmp_path, clock=clock)
    assert store.get_state("clickhouse") == BreakerState.CLOSED


def test_store_without_directory_keeps_state_in_memory(clock: FakeClock) -> None:
    """GIVEN a store with no health_dir
    WHEN I set the state to OPEN
    THEN no exception is raised and the state is recorded.
    """
    store = MemoryHealthStore(health_dir=None, clock=clock)
    store.set_state("clickhouse", BreakerState.OPEN)
    assert store.get_state("clickhouse") == BreakerState.OPEN


# ---------------------------------------------------------------------------
# opened_at anchoring
# ---------------------------------------------------------------------------


def test_opened_at_anchors_on_first_open_transition(
    store: MemoryHealthStore, clock: FakeClock
) -> None:
    """GIVEN a CLOSED service
    WHEN I call set_state(OPEN) twice with time advanced between
    THEN opened_at equals the value recorded on the first call.
    """
    store.set_state("clickhouse", BreakerState.OPEN)
    first = store.get_last_failure("clickhouse")
    clock.advance(60.0)
    store.set_state("clickhouse", BreakerState.OPEN)
    assert store.get_last_failure("clickhouse") == first


def test_opened_at_is_cleared_on_close(store: MemoryHealthStore, clock: FakeClock) -> None:
    """GIVEN an OPEN service
    WHEN I set the state to CLOSED
    THEN get_last_failure returns None.
    """
    store.set_state("clickhouse", BreakerState.OPEN)
    store.set_state("clickhouse", BreakerState.CLOSED)
    assert store.get_last_failure("clickhouse") is None


# ---------------------------------------------------------------------------
# record_failure debounce
# ---------------------------------------------------------------------------


def test_first_failure_records_one(store: MemoryHealthStore) -> None:
    """GIVEN a clean store
    WHEN I record one failure
    THEN the returned count is 1.
    """
    assert store.record_failure("clickhouse", debounce_seconds=10.0) == 1


def test_failure_inside_debounce_is_ignored(store: MemoryHealthStore, clock: FakeClock) -> None:
    """GIVEN a store with a 10 second debounce window
    WHEN I record a failure, advance 5 seconds, and record again
    THEN the second call returns 1 (debounced).
    """
    assert store.record_failure("clickhouse", debounce_seconds=10.0) == 1
    clock.advance(5.0)
    assert store.record_failure("clickhouse", debounce_seconds=10.0) == 1


def test_failure_after_debounce_counts(store: MemoryHealthStore, clock: FakeClock) -> None:
    """GIVEN a store with a 10 second debounce window
    WHEN I record a failure, advance 11 seconds, and record again
    THEN the second call returns 2.
    """
    assert store.record_failure("clickhouse", debounce_seconds=10.0) == 1
    clock.advance(11.0)
    assert store.record_failure("clickhouse", debounce_seconds=10.0) == 2


def test_zero_debounce_counts_every_call(store: MemoryHealthStore) -> None:
    """GIVEN a store with a zero debounce window
    WHEN I record three failures in a row
    THEN the returns are 1, 2, 3.
    """
    assert store.record_failure("clickhouse", debounce_seconds=0.0) == 1
    assert store.record_failure("clickhouse", debounce_seconds=0.0) == 2
    assert store.record_failure("clickhouse", debounce_seconds=0.0) == 3


# ---------------------------------------------------------------------------
# reset
# ---------------------------------------------------------------------------


def test_reset_clears_state_and_snapshot(store: MemoryHealthStore, tmp_path: Path) -> None:
    """GIVEN an OPEN service with recorded failures
    WHEN I call reset
    THEN state is CLOSED, count is 0, last_failure is None, snapshot removed.
    """
    store.record_failure("clickhouse", debounce_seconds=0.0)
    store.set_state("clickhouse", BreakerState.OPEN)
    store.reset("clickhouse")
    assert store.get_state("clickhouse") == BreakerState.CLOSED
    assert store.get_failures("clickhouse") == 0
    assert store.get_last_failure("clickhouse") is None
    assert not (tmp_path / "clickhouse.json").exists()


# ---------------------------------------------------------------------------
# Property tests
# ---------------------------------------------------------------------------


@settings(max_examples=100, deadline=None)
@given(count=st.integers(min_value=1, max_value=20))
def test_record_failure_with_zero_debounce_matches_count(count: int) -> None:
    """GIVEN a store with zero debounce
    WHEN I record N failures
    THEN get_failures returns N.
    """
    store = MemoryHealthStore(health_dir=None, clock=FakeClock())
    for _ in range(count):
        store.record_failure("svc", debounce_seconds=0.0)
    assert store.get_failures("svc") == count


@settings(max_examples=50, deadline=None)
@given(
    name=st.text(
        min_size=1,
        max_size=15,
        alphabet=st.characters(whitelist_categories=("L", "N")),
    ),
)
def test_open_then_closed_leaves_no_snapshot(tmp_path_factory, name: str) -> None:
    """GIVEN a fresh directory
    WHEN I set OPEN then CLOSED for a random name
    THEN the directory contains no JSON files.
    """
    tmp = tmp_path_factory.mktemp("health")
    store = MemoryHealthStore(tmp, clock=FakeClock())
    store.set_state(name, BreakerState.OPEN)
    store.set_state(name, BreakerState.CLOSED)
    assert list(tmp.glob("*.json")) == []


class _FakeRemoteCall:
    """A pending remote call. `.remote()` resolves to a canned value."""

    def __init__(self, value: Any) -> None:
        self._value = value

    def remote(self, *args: Any) -> Any:
        self._value.last_args = args
        return self._value


class _FakeReturn:
    """Marker object returned by FakeRay.get. Records the value."""

    def __init__(self, value: Any) -> None:
        self.value = value
        self.last_args: tuple = ()


class FakeRay:
    """Minimal stand-in for the ray module."""

    def __init__(self) -> None:
        self.gets: list[Any] = []

    def get(self, remote_call: _FakeRemoteCall) -> Any:
        self.gets.append(remote_call)
        return remote_call.remote().value


class FakeActor:
    """Minimal stand-in for a Ray actor handle."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple]] = []

    def get_state(self, name: str) -> _FakeRemoteCall:
        self.calls.append(("get_state", (name,)))
        return _FakeRemoteCall(_FakeReturn(BreakerState.OPEN))

    def get_failures(self, name: str) -> _FakeRemoteCall:
        self.calls.append(("get_failures", (name,)))
        return _FakeRemoteCall(_FakeReturn(3))

    def get_last_failure(self, name: str) -> _FakeRemoteCall:
        self.calls.append(("get_last_failure", (name,)))
        return _FakeRemoteCall(_FakeReturn(1_700_000_000.0))

    def set_state(self, name: str, state: BreakerState) -> _FakeRemoteCall:
        self.calls.append(("set_state", (name, state)))
        return _FakeRemoteCall(_FakeReturn(None))

    def record_failure(self, name: str, debounce: float = 5.0) -> _FakeRemoteCall:
        self.calls.append(("record_failure", (name, debounce)))
        return _FakeRemoteCall(_FakeReturn(4))

    def reset(self, name: str) -> _FakeRemoteCall:
        self.calls.append(("reset", (name,)))
        return _FakeRemoteCall(_FakeReturn(None))


def _store_with(fake_ray: FakeRay, actor: FakeActor) -> RayHealthStore:
    """Build a RayHealthStore whose `_ray` is the fake."""
    store = RayHealthStore(actor=actor)
    store._ray = fake_ray  # type: ignore[attr-defined]
    return store


def test_requires_ray_installed() -> None:
    """GIVEN ray is not available in the module
    WHEN I try to build a RayHealthStore
    THEN RuntimeError is raised.

    (This test uses a temporary re-assignment of the module-level ray
    attribute — the only place a module attribute is set. It is not
    monkeypatch and it does not touch the class under test.)
    """

    original = backend_mod.ray
    backend_mod.ray = None
    try:
        with pytest.raises(RuntimeError, match="requires ray"):
            RayHealthStore(actor=object())
    finally:
        backend_mod.ray = original


def test_get_state_forwards_to_actor() -> None:
    """GIVEN a RayHealthStore over a fake actor
    WHEN I call get_state("clickhouse")
    THEN the result is OPEN and the actor received ("clickhouse",).
    """
    ray, actor = FakeRay(), FakeActor()
    store = _store_with(ray, actor)
    assert store.get_state("clickhouse") == BreakerState.OPEN
    assert actor.calls == [("get_state", ("clickhouse",))]


def test_get_failures_forwards_to_actor() -> None:
    """GIVEN a RayHealthStore
    WHEN I call get_failures
    THEN the result is the actor's value.
    """
    ray, actor = FakeRay(), FakeActor()
    store = _store_with(ray, actor)
    assert store.get_failures("clickhouse") == 3


def test_get_last_failure_forwards_to_actor() -> None:
    """GIVEN a RayHealthStore
    WHEN I call get_last_failure
    THEN the result is the actor's value.
    """
    ray, actor = FakeRay(), FakeActor()
    store = _store_with(ray, actor)
    assert store.get_last_failure("clickhouse") == 1_700_000_000.0


def test_set_state_forwards_state_argument() -> None:
    """GIVEN a RayHealthStore
    WHEN I call set_state("clickhouse", OPEN)
    THEN the actor received both arguments in order.
    """
    ray, actor = FakeRay(), FakeActor()
    store = _store_with(ray, actor)
    store.set_state("clickhouse", BreakerState.OPEN)
    assert actor.calls == [("set_state", ("clickhouse", BreakerState.OPEN))]


def test_record_failure_forwards_debounce_argument() -> None:
    """GIVEN a RayHealthStore
    WHEN I call record_failure with debounce=12
    THEN the actor received the same debounce value.
    """
    ray, actor = FakeRay(), FakeActor()
    store = _store_with(ray, actor)
    assert store.record_failure("clickhouse", debounce_seconds=12.0) == 4
    assert actor.calls == [("record_failure", ("clickhouse", 12.0))]


def test_reset_forwards_to_actor() -> None:
    """GIVEN a RayHealthStore
    WHEN I call reset
    THEN the actor received a reset for the same name.
    """
    ray, actor = FakeRay(), FakeActor()
    store = _store_with(ray, actor)
    store.reset("clickhouse")
    assert actor.calls == [("reset", ("clickhouse",))]
