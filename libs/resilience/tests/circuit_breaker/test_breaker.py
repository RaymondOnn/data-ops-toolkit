import pytest
from resilience.circuit_breaker import (
    BreakerPolicy,
    CircuitBreaker,
    CircuitOpen,
    MemoryBreakerStore,
)
from resilience.circuit_breaker.base import BreakerState

POLICY = BreakerPolicy(failure_threshold=3, cooldown_secs=100, failure_debounce_secs=0)


class FakeClock:
    def __init__(self, now=1000.0):
        self.now = now

    def __call__(self):
        return self.now


class CountingStore(MemoryBreakerStore):
    admits = 0

    def admit(self, name, policy):
        self.admits += 1
        return super().admit(name, policy)


class Flaky:
    """Callable that raises while `broken` is set."""

    def __init__(self):
        self.broken = False
        self.calls = 0

    def __call__(self):
        self.calls += 1
        if self.broken:
            raise ConnectionError("down")
        return "ok"


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def store(clock):
    return CountingStore(clock=clock)


def make(store, clock, name="db", ttl=2.0):
    return CircuitBreaker(
        name,
        POLICY,
        store=store,
        tracked_exceptions=(ConnectionError,),
        cache_ttl_secs=ttl,
        clock=clock,
    )


def trip(breaker, svc):
    svc.broken = True
    for _ in range(3):
        with pytest.raises(ConnectionError):
            breaker.call(svc)


def test_opens_after_threshold_and_stops_calling_service(store, clock):
    """
    GIVEN a failing service and a threshold of 3
    WHEN the breaker is called 3 times and then a 4th time
    THEN the first three raise the real error, the 4th raises CircuitOpen with the retry time, and the service was called only 3 times
    """
    b, svc = make(store, clock), Flaky()
    trip(b, svc)
    with pytest.raises(CircuitOpen, match="retry in 100s"):
        b.call(svc)
    assert svc.calls == 3


def test_untracked_exceptions_do_not_count(store, clock):
    """
    GIVEN a function raising an exception that is not in tracked_exceptions
    WHEN it fails 5 times
    THEN the errors propagate but no failures are recorded
    """
    b = make(store, clock)

    def bad():
        raise ValueError

    for _ in range(5):
        with pytest.raises(ValueError):
            b.call(bad)
    assert store.get("db").failures == 0


def test_only_consecutive_failures_count(store, clock):
    """
    GIVEN two failures followed by a success, then two more failures
    WHEN the breaker handles all five calls
    THEN the circuit stays CLOSED because the success reset the streak
    """
    b, svc = make(store, clock), Flaky()
    svc.broken = True
    for _ in range(2):
        with pytest.raises(ConnectionError):
            b.call(svc)
    svc.broken = False
    b.call(svc)  # success resets the streak
    svc.broken = True
    for _ in range(2):
        with pytest.raises(ConnectionError):
            b.call(svc)
    assert store.get("db").state is BreakerState.CLOSED


def test_recovers_after_cooldown_when_probe_succeeds(store, clock):
    """
    GIVEN a tripped circuit and a service that has recovered
    WHEN the cooldown elapses and a call is made
    THEN the call goes through as the probe, the circuit closes, and later calls succeed
    """
    b, svc = make(store, clock), Flaky()
    trip(b, svc)
    clock.now += 100
    svc.broken = False
    assert b.call(svc) == "ok"
    assert store.get("db").state is BreakerState.CLOSED
    assert b.call(svc) == "ok"


def test_failed_probe_restarts_the_cooldown(store, clock):
    """
    GIVEN a tripped circuit whose probe call fails
    WHEN calls are made 99s and then 100s after the failed probe
    THEN the first is rejected and the second is allowed, proving the cooldown restarted at the failed probe
    """
    b, svc = make(store, clock), Flaky()
    trip(b, svc)
    clock.now += 100
    with pytest.raises(ConnectionError):  # the probe
        b.call(svc)
    clock.now += 99
    with pytest.raises(CircuitOpen):
        b.call(svc)
    clock.now += 1
    svc.broken = False
    assert b.call(svc) == "ok"


def test_healthy_traffic_skips_the_store(store, clock):
    """
    GIVEN a healthy service and a 2s cache TTL
    WHEN 10 calls are made, then 3s pass and another call is made
    THEN the store is consulted once for the first 10 calls and once more after the cache expires
    """
    b, svc = make(store, clock), Flaky()
    for _ in range(10):
        b.call(svc)
    assert store.admits == 1
    clock.now += 3  # past the 2s cache
    b.call(svc)
    assert store.admits == 2


def test_zero_ttl_asks_store_every_time(store, clock):
    """
    GIVEN a cache TTL of 0
    WHEN 4 calls are made
    THEN the store is consulted on every call
    """
    b, svc = make(store, clock, ttl=0), Flaky()
    for _ in range(4):
        b.call(svc)
    assert store.admits == 4


def test_breakers_sharing_a_store_share_state(store, clock):
    """
    GIVEN two breakers for the same service sharing one store
    WHEN the first breaker trips the circuit
    THEN the second breaker rejects calls with CircuitOpen
    """
    a, b = make(store, clock, ttl=0), make(store, clock, ttl=0)
    trip(a, Flaky())
    with pytest.raises(CircuitOpen):
        b.call(Flaky())


def test_store_outage_fails_open(clock):
    """
    GIVEN a store that raises on every operation
    WHEN calls are made, including one where the service itself fails
    THEN calls still go through (fail open) and the service's own error is raised, not the store's
    """

    class Broken(MemoryBreakerStore):
        def admit(self, *a):
            raise RuntimeError("ray actor died")

        def record_failure(self, *a):
            raise RuntimeError("ray actor died")

    b, svc = make(Broken(clock=clock), clock), Flaky()
    assert b.call(svc) == "ok"
    svc.broken = True
    with pytest.raises(ConnectionError):  # original error, not the store's
        b.call(svc)


def test_usable_as_decorator(store, clock):
    """
    GIVEN a breaker used as a decorator on a function
    WHEN the decorated function is called
    THEN it runs and returns its normal result
    """
    b = make(store, clock)
    calls = []

    @b
    def fetch(x):
        calls.append(x)
        return x * 2

    assert fetch(2) == 4 and calls == [2]


def test_local_use_needs_no_store():
    """
    GIVEN a breaker created without a store and a threshold of 2
    WHEN the decorated function fails twice and is called again
    THEN the third call is rejected with CircuitOpen, with no store configured
    """

    @CircuitBreaker(
        "payments",
        BreakerPolicy(failure_threshold=2, cooldown_secs=100, failure_debounce_secs=0),
        tracked_exceptions=(ConnectionError,),
    )
    def fetch():
        raise ConnectionError

    for _ in range(2):
        with pytest.raises(ConnectionError):
            fetch()
    with pytest.raises(CircuitOpen):
        fetch()
