import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from resilience.circuit_breaker.base import BreakerState
from resilience.circuit_breaker.state import BreakerPolicy
from resilience.circuit_breaker.store import MemoryBreakerStore

P = BreakerPolicy(failure_threshold=2, cooldown_secs=100, failure_debounce_secs=0)


class FakeClock:
    def __init__(self, now=1000.0):
        self.now = now

    def __call__(self):
        return self.now


def trip(store, name="db"):
    store.record_failure(name, P)
    store.record_failure(name, P)


def snapshot(directory):
    """The services currently listed in the snapshot file."""
    return json.loads((directory / "health.json").read_text())["services"]


def test_names_are_case_insensitive():
    """
    GIVEN failures recorded under the name 'DB'
    WHEN the health is read under 'db'
    THEN the same OPEN record is returned
    """
    store = MemoryBreakerStore()
    trip(store, "DB")
    assert store.get("db").state is BreakerState.OPEN


def test_open_and_half_open_are_persisted_and_closing_removes_them(tmp_path):
    """
    GIVEN a store with a health directory
    WHEN a service trips OPEN, becomes the HALF_OPEN probe, then succeeds
    THEN the snapshot lists it as OPEN, then HALF_OPEN, then no longer lists it
    """
    clock = FakeClock()
    store = MemoryBreakerStore(tmp_path, clock=clock)
    trip(store)
    assert snapshot(tmp_path)["db"]["state"] == "OPEN"
    clock.now += 100
    assert store.admit("db", P).retry_after is None  # becomes the probe
    assert snapshot(tmp_path)["db"]["state"] == "HALF_OPEN"
    store.record_success("db")
    assert "db" not in snapshot(tmp_path)


def test_all_services_share_one_snapshot_file(tmp_path):
    """
    GIVEN two services that have tripped OPEN
    WHEN one of them is reset
    THEN a single health.json lists both, then only the one still open
    """
    store = MemoryBreakerStore(tmp_path)
    trip(store, "db")
    trip(store, "cache")
    assert set(snapshot(tmp_path)) == {"db", "cache"}
    store.reset("db")
    assert set(snapshot(tmp_path)) == {"cache"}
    assert [p.name for p in tmp_path.iterdir()] == ["health.json"]


def test_failures_below_threshold_are_not_written_to_disk(tmp_path):
    """
    GIVEN a CLOSED service
    WHEN it records a failure that does not reach the threshold
    THEN nothing is written to disk
    """
    store = MemoryBreakerStore(tmp_path)
    store.record_failure("db", P)
    assert not (tmp_path / "health.json").exists()


def test_state_survives_restart(tmp_path):
    """
    GIVEN a service that tripped OPEN in a previous store instance
    WHEN a new store is created on the same directory
    THEN it reports OPEN with the original opened_at
    """
    trip(MemoryBreakerStore(tmp_path, clock=FakeClock(1000.0)))
    health = MemoryBreakerStore(tmp_path).get("db")
    assert (health.state, health.opened_at) == (BreakerState.OPEN, 1000.0)


def test_corrupt_snapshot_is_ignored(tmp_path):
    """
    GIVEN a health.json containing invalid JSON
    WHEN a store is created on that directory and a service trips
    THEN startup succeeds, the service starts CLOSED, and a valid snapshot is written
    """
    (tmp_path / "health.json").write_text("{nope")
    store = MemoryBreakerStore(tmp_path)
    assert store.get("db").state is BreakerState.CLOSED
    trip(store)
    assert snapshot(tmp_path)["db"]["state"] == "OPEN"


def test_one_bad_entry_does_not_discard_the_rest(tmp_path):
    """
    GIVEN a snapshot with one valid entry and one with an unknown state
    WHEN a store is created on that directory
    THEN the valid service is restored and the bad one is skipped
    """
    (tmp_path / "health.json").write_text(
        json.dumps(
            {
                "services": {
                    "db": {"state": "OPEN", "failures": 3, "opened_at": 5.0},
                    "cache": {"state": "bogus"},
                }
            }
        )
    )
    store = MemoryBreakerStore(tmp_path)
    assert store.get("db").state is BreakerState.OPEN
    assert store.get("cache").state is BreakerState.CLOSED


def test_disk_failure_never_breaks_the_store(tmp_path, monkeypatch):
    """
    GIVEN a store whose disk writes raise OSError
    WHEN a service trips OPEN
    THEN no exception escapes and the in-memory state is still OPEN
    """
    store = MemoryBreakerStore(tmp_path)

    def boom(*a, **k):
        raise OSError("disk full")

    monkeypatch.setattr(Path, "write_text", boom)
    trip(store)
    assert store.get("db").state is BreakerState.OPEN


def test_exactly_one_caller_wins_the_probe_under_contention():
    """
    GIVEN an OPEN service whose cooldown has elapsed and 32 threads calling admit at once
    WHEN they all race for admission
    THEN exactly one is allowed through as the probe
    """
    clock = FakeClock()
    store = MemoryBreakerStore(clock=clock)
    trip(store)
    clock.now += 100
    with ThreadPoolExecutor(32) as pool:
        results = list(pool.map(lambda _: store.admit("db", P), range(32)))
    assert sum(r.retry_after is None for r in results) == 1


def test_reset_forces_closed(tmp_path):
    """
    GIVEN an OPEN service that is listed in the snapshot
    WHEN an operator resets it
    THEN it is CLOSED and no longer listed in the snapshot
    """
    store = MemoryBreakerStore(tmp_path)
    trip(store)
    store.reset("db")
    assert store.get("db").state is BreakerState.CLOSED and "db" not in snapshot(tmp_path)
