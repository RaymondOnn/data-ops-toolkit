import pytest
from resilience.circuit_breaker import state
from resilience.circuit_breaker.base import BreakerState
from resilience.circuit_breaker.state import BreakerPolicy, BreakerRecord

P = BreakerPolicy(failure_threshold=3, cooldown_secs=100, failure_debounce_secs=0)
OPEN = BreakerRecord(BreakerState.OPEN, 3, opened_at=0.0)


def fail_n(h, n, policy=P):
    for i in range(n):
        h = state.record_failure(h, float(i), policy)
    return h


def test_opens_when_threshold_reached():
    """
    GIVEN a CLOSED service with 2 failures and a threshold of 3
    WHEN a third failure is recorded
    THEN the state becomes OPEN and opened_at is that failure's time
    """
    h = fail_n(BreakerRecord(), 2)
    assert (h.state, h.failures) == (BreakerState.CLOSED, 2)
    h = state.record_failure(h, 10.0, P)
    assert (h.state, h.opened_at) == (BreakerState.OPEN, 10.0)


def test_debounce_counts_close_failures_once():
    """
    GIVEN a 5s debounce window and one recorded failure
    WHEN another failure arrives 4.9s later, then one at exactly 5s
    THEN the first is ignored and the second is counted
    """
    p = BreakerPolicy(3, 100, failure_debounce_secs=5)
    h = state.record_failure(BreakerRecord(), 0.0, p)
    assert state.record_failure(h, 4.9, p) == h
    assert state.record_failure(h, 5.0, p).failures == 2


def test_success_resets_failure_streak():
    """
    GIVEN a CLOSED service with 2 consecutive failures
    WHEN a success is recorded
    THEN the health returns to the pristine default (0 failures)
    """
    assert state.record_success(fail_n(BreakerRecord(), 2)) == BreakerRecord()


def test_open_rejects_during_cooldown():
    """
    GIVEN an OPEN service whose cooldown is 100s and which opened 40s ago
    WHEN a call is admitted
    THEN it is rejected with retry_after of 60s and the health is unchanged
    """
    adm = state.admit(OPEN, 40.0, P)
    assert adm.retry_after == 60 and adm.health == OPEN


def test_first_caller_after_cooldown_becomes_probe():
    """
    GIVEN an OPEN service whose cooldown has just elapsed
    WHEN a call is admitted
    THEN it is allowed and the state becomes HALF_OPEN, restarted at the current time
    """
    adm = state.admit(OPEN, 100.0, P)
    assert adm.retry_after is None
    assert (adm.health.state, adm.health.opened_at) == (BreakerState.HALF_OPEN, 100.0)


def test_only_one_probe_at_a_time():
    """
    GIVEN a probe already in flight (HALF_OPEN)
    WHEN another call is admitted 1s later
    THEN it is rejected with the rest of the probe window as retry_after
    """
    probe = state.admit(OPEN, 100.0, P).health
    assert state.admit(probe, 101.0, P).retry_after == 99


def test_lost_probe_expires_and_next_caller_probes():
    """
    GIVEN a HALF_OPEN probe that never reported back
    WHEN a call is admitted after a full cooldown has passed
    THEN it is allowed as a new probe and the phase start is renewed
    """
    probe = state.admit(OPEN, 100.0, P).health
    adm = state.admit(probe, 200.0, P)
    assert adm.retry_after is None and adm.health.opened_at == 200.0


def test_probe_success_closes():
    """
    GIVEN a probe in flight (HALF_OPEN)
    WHEN the probe succeeds
    THEN the circuit closes with the default healthy state
    """
    probe = state.admit(OPEN, 100.0, P).health
    assert state.record_success(probe) == BreakerRecord()


def test_probe_failure_reopens_and_restarts_cooldown():
    """
    GIVEN a probe in flight that fails at t=130
    WHEN the next call is admitted at t=200
    THEN the state is OPEN again and the cooldown is measured from 130, so 30s remain
    """
    probe = state.admit(OPEN, 100.0, P).health
    h = state.record_failure(probe, 130.0, P)
    assert (h.state, h.opened_at) == (BreakerState.OPEN, 130.0)
    assert state.admit(h, 200.0, P).retry_after == 30  # measured from 130, not from 0


def test_late_results_while_open_are_ignored():
    """
    GIVEN an OPEN service
    WHEN a straggler call that started before the trip reports success or failure
    THEN the health is left untouched
    """
    assert state.record_success(OPEN) == OPEN
    assert state.record_failure(OPEN, 50.0, P) == OPEN


def test_missing_open_time_allows_a_probe():
    """
    GIVEN a non-CLOSED service with no recorded opened_at (e.g. a damaged snapshot)
    WHEN a call is admitted
    THEN it is allowed through as a probe instead of being locked out forever
    """
    assert state.admit(BreakerRecord(BreakerState.OPEN, 3, None), 5.0, P).retry_after is None


def test_policy_validation():
    """
    GIVEN invalid policy values (threshold below 1, negative cooldown)
    WHEN a BreakerPolicy is constructed
    THEN ValueError is raised
    """
    with pytest.raises(ValueError):
        BreakerPolicy(failure_threshold=0)
    with pytest.raises(ValueError):
        BreakerPolicy(cooldown_secs=-1)
