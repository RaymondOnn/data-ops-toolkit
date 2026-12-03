"""Tests for system health monitoring.

Every test builds a SystemMonitor with injected disk_usage, vitals, and clock.
No monkeypatch.

The SystemMonitor class must expose reset_for_testing() (see note in the
conversation). The fixture calls it to clear the Singleton between tests.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ingestion.services.health.system import (
    DISK_THRESHOLD_BLOCKED,
    DISK_THRESHOLD_CRITICAL,
    DISK_THRESHOLD_WARN,
    MEMORY_THRESHOLD_BLOCKED,
    MEMORY_THRESHOLD_WARN,
    BlockedResource,
    BlockedState,
    DegradedState,
    HealthyState,
    SystemHealth,
    SystemHealthState,
    SystemMonitor,
    evaluate_system_health,
)


class FakeClock:
    """Deterministic wall-clock."""

    def __init__(self, start: float = 0.0) -> None:
        self._now = start

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


@pytest.fixture(autouse=True)
def _reset_singleton() -> Iterator[None]:
    SystemMonitor.reset_for_testing()
    yield
    SystemMonitor.reset_for_testing()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(start=1_000.0)


def _build(
    tmp_path: Path,
    clock: FakeClock,
    *,
    disk_pct: float = 10.0,
    mem_pct: float = 10.0,
) -> SystemMonitor:
    """Construct a SystemMonitor with deterministic collaborators."""
    return SystemMonitor(
        tmp_path,
        disk_usage=lambda _p: disk_pct,
        vitals=lambda: {"mem_pct": mem_pct, "cpu_pct": 0.0},
        clock=clock,
    )


# ---------------------------------------------------------------------------
# Threshold evaluation (pure state machine)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "disk_pct, expected_state, arms_cooldown",
    [
        (0.0, HealthyState, False),
        (74.999, HealthyState, False),
        (75.0, DegradedState, False),
        (84.999, DegradedState, False),
        (85.0, DegradedState, True),  # critical -> cooldown armed
        (94.999, DegradedState, True),
        (95.0, BlockedState, True),  # blocked -> cooldown armed
        (100.0, BlockedState, True),
    ],
)
def test_evaluate_disk_boundaries(
    disk_pct: float, expected_state: type, arms_cooldown: bool
) -> None:
    """GIVEN a disk value at each boundary
    WHEN I evaluate it via evaluate_system_health
    THEN the state class and cooldown match the documented bands.
    Mutating any >= to > must fail one of these cases.
    """
    now = 100.0
    state, cooldown = evaluate_system_health(
        disk_pct=disk_pct,
        mem_pct=10.0,
        now=now,
        cooldown_until=0.0,
        cooldown_duration_secs=300.0,
    )
    assert isinstance(state, expected_state)
    if arms_cooldown:
        assert cooldown == now + 300.0
    else:
        assert cooldown == 0.0


@pytest.mark.parametrize(
    "mem_pct, expected_state",
    [
        (0.0, HealthyState),
        (79.999, HealthyState),
        (80.0, DegradedState),
        (94.999, DegradedState),
        (95.0, BlockedState),
        (100.0, BlockedState),
    ],
)
def test_evaluate_memory_boundaries(mem_pct: float, expected_state: type) -> None:
    """GIVEN a memory value at each boundary
    WHEN I evaluate it via evaluate_system_health
    THEN the state class matches the documented bands.
    """
    state, _ = evaluate_system_health(
        disk_pct=10.0,
        mem_pct=mem_pct,
        now=100.0,
        cooldown_until=0.0,
    )
    assert isinstance(state, expected_state)


# ---------------------------------------------------------------------------
# State precedence (blocked > degraded > healthy)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "disk_pct, mem_pct, expected_state",
    [
        (10.0, 10.0, HealthyState),
        (76.0, 10.0, DegradedState),
        (10.0, 81.0, DegradedState),
        (86.0, 81.0, DegradedState),  # disk critical still DegradedState this tick
        (76.0, 91.0, DegradedState),
        (96.0, 10.0, BlockedState),
        (10.0, 96.0, BlockedState),
        (99.0, 99.0, BlockedState),
    ],
)
def test_evaluate_state_precedence(disk_pct: float, mem_pct: float, expected_state: type) -> None:
    """GIVEN a disk/memory pair
    WHEN I evaluate state
    THEN the worse of the two determines the state class.
    """
    state, _ = evaluate_system_health(
        disk_pct=disk_pct,
        mem_pct=mem_pct,
        now=100.0,
        cooldown_until=0.0,
    )
    assert isinstance(state, expected_state)


def test_blocked_state_prioritises_disk_over_memory() -> None:
    """GIVEN both disk and memory are above the blocked threshold
    WHEN I evaluate state
    THEN disk is reported (checked first).
    """
    state, _ = evaluate_system_health(
        disk_pct=96.0,
        mem_pct=96.0,
        now=100.0,
        cooldown_until=0.0,
    )
    assert isinstance(state, BlockedState)
    assert state.resource == BlockedResource.DISK


def test_disk_critical_next_tick_is_blocked() -> None:
    """GIVEN disk crosses critical inside one evaluation
    WHEN the returned cooldown is fed back in on the next tick
    THEN the next evaluation returns BlockedState(DISK_COOLDOWN).
    """
    now = 100.0
    state1, cooldown = evaluate_system_health(
        disk_pct=86.0,
        mem_pct=10.0,
        now=now,
        cooldown_until=0.0,
        cooldown_duration_secs=300.0,
    )
    assert isinstance(state1, DegradedState)
    assert cooldown == now + 300.0

    state2, cooldown2 = evaluate_system_health(
        disk_pct=86.0,
        mem_pct=10.0,
        now=now + 1.0,
        cooldown_until=cooldown,
        cooldown_duration_secs=300.0,
    )
    assert isinstance(state2, BlockedState)
    assert state2.resource == BlockedResource.DISK_COOLDOWN
    assert cooldown2 == cooldown


# ---------------------------------------------------------------------------
# SystemHealth struct
# ---------------------------------------------------------------------------


def test_system_health_status_name() -> None:
    """GIVEN a healthy state
    WHEN I read status_name
    THEN it is 'healthy'.
    """
    h = SystemHealth(10.0, 20.0, HealthyState(disk_usage_pct=10.0, memory_usage_pct=20.0))
    assert h.status_name == "healthy"


def test_message_contains_both_percentages() -> None:
    """GIVEN disk=10 and memory=20
    WHEN I call message
    THEN the string contains '10.0%' and '20.0%'.
    """
    h = SystemHealth(10.0, 20.0, HealthyState(disk_usage_pct=10.0, memory_usage_pct=20.0))
    msg = h.message()
    assert "10.0%" in msg
    assert "20.0%" in msg


def test_message_includes_reasons_when_degraded() -> None:
    """GIVEN a degraded state with reasons
    WHEN I call message
    THEN the reasons appear in the string.
    """
    state = DegradedState(
        disk_usage_pct=80.0,
        memory_usage_pct=10.0,
        reasons=("Disk pressure elevated (80.0%)",),
    )
    msg = SystemHealth(80.0, 10.0, state).message()
    assert "Disk pressure elevated" in msg


# ---------------------------------------------------------------------------
# Monitor: caching
# ---------------------------------------------------------------------------


def test_report_returns_cached_after_check(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a monitor
    WHEN I call check and then read report within the TTL
    THEN report returns the instance cached by check.
    """
    m = _build(tmp_path, clock)
    first = m.check()
    assert m.report is first


def test_report_refreshes_after_ttl(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a monitor with a 10 second TTL
    WHEN I read the report, advance 11 seconds, and read again
    THEN the second read returns a different instance.
    """
    m = _build(tmp_path, clock)
    first = m.report
    clock.advance(m._report_ttl_secs + 1.0)
    second = m.report
    assert first is not second


# ---------------------------------------------------------------------------
# Monitor: check exception fallback
# ---------------------------------------------------------------------------


def test_check_returns_healthy_when_vitals_raise(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a vitals function that raises
    WHEN I call check
    THEN a HealthyState report is returned and no exception propagates.
    """

    def boom() -> dict:
        raise OSError("vitals broken")

    m = SystemMonitor(
        tmp_path,
        disk_usage=lambda _p: 10.0,
        vitals=boom,
        clock=clock,
    )
    assert isinstance(m.check().state, HealthyState)


# ---------------------------------------------------------------------------
# Monitor: disk cooldown
# ---------------------------------------------------------------------------


def test_disk_critical_trips_cooldown(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN disk usage is at or above critical
    WHEN I call check
    THEN the cooldown window is set and is_disk_blocked returns True.
    """
    m = _build(tmp_path, clock, disk_pct=86.0, mem_pct=10.0)
    m.check()
    assert m._disk_blocked_until > 0
    assert m.is_disk_blocked() is True


def test_disk_healthy_does_not_trip_cooldown(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN disk usage is HEALTHY
    WHEN I call check
    THEN the cooldown window stays at zero.
    """
    m = _build(tmp_path, clock, disk_pct=10.0, mem_pct=10.0)
    m.check()
    assert m._disk_blocked_until == 0.0


def test_is_disk_blocked_short_circuits_on_cooldown(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN an active cooldown and a healthy current report
    WHEN I call is_disk_blocked
    THEN the result is True (cooldown wins).
    """
    m = _build(tmp_path, clock, disk_pct=10.0, mem_pct=10.0)
    m.check()
    m._disk_blocked_until = clock() + 300.0
    assert m.is_disk_blocked() is True


def test_is_disk_blocked_false_when_healthy(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a healthy report and no cooldown
    WHEN I call is_disk_blocked
    THEN the result is False.
    """
    m = _build(tmp_path, clock, disk_pct=10.0, mem_pct=10.0)
    assert m.is_disk_blocked() is False


def test_is_memory_blocked_when_memory_blocked(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN memory usage is BLOCKED
    WHEN I call is_memory_blocked
    THEN the result is True.
    """
    m = _build(tmp_path, clock, disk_pct=10.0, mem_pct=96.0)
    assert m.is_memory_blocked() is True


# ---------------------------------------------------------------------------
# Monitor: predicates
# ---------------------------------------------------------------------------


def test_predicates_healthy(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a healthy state
    WHEN I read the predicates
    THEN only the healthy values are returned.
    """
    m = _build(tmp_path, clock, disk_pct=10.0, mem_pct=10.0)
    assert m.is_degraded() is False
    assert m.is_disk_blocked() is False
    assert m.is_memory_blocked() is False
    assert m.state.can_dispatch is True
    assert m.state.should_throttle is False


def test_predicates_degraded_without_cooldown(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN disk=80 (warn, below critical), memory=10
    WHEN I read the predicates
    THEN is_degraded is True and dispatch is still allowed.
    """
    m = _build(tmp_path, clock, disk_pct=80.0, mem_pct=10.0)
    assert m.is_degraded() is True
    assert m.is_disk_blocked() is False
    assert m.state.can_dispatch is True
    assert m.state.should_throttle is True


def test_predicates_blocked_disk(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN disk=96 (blocked), memory=10
    WHEN I read the predicates
    THEN is_disk_blocked is True and dispatch is disabled.
    """
    m = _build(tmp_path, clock, disk_pct=96.0, mem_pct=10.0)
    assert m.is_degraded() is False
    assert m.is_disk_blocked() is True
    assert m.is_memory_blocked() is False
    assert m.state.can_dispatch is False
    assert m.state.should_throttle is True


def test_predicates_blocked_memory(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN disk=10, memory=96 (blocked)
    WHEN I read the predicates
    THEN is_memory_blocked is True and dispatch is disabled.
    """
    m = _build(tmp_path, clock, disk_pct=10.0, mem_pct=96.0)
    assert m.is_degraded() is False
    assert m.is_disk_blocked() is False
    assert m.is_memory_blocked() is True
    assert m.state.can_dispatch is False


def test_disk_critical_with_cooldown_reports_blocked_not_degraded(
    tmp_path: Path, clock: FakeClock
) -> None:
    """GIVEN disk=86 (critical) which arms the cooldown
    WHEN I read the predicates
    THEN is_degraded is False and is_disk_blocked is True
    (cooldown wins).
    """
    m = _build(tmp_path, clock, disk_pct=86.0, mem_pct=10.0)
    assert m.is_degraded() is False
    assert m.is_disk_blocked() is True


# ---------------------------------------------------------------------------
# Monitor: getters and force_refresh
# ---------------------------------------------------------------------------


def test_get_disk_usage_returns_cached_value(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a monitor with cached disk=42
    WHEN I call get_disk_usage
    THEN the result is 42.
    """
    m = _build(tmp_path, clock, disk_pct=42.0, mem_pct=10.0)
    assert m.get_disk_usage() == 42.0


def test_get_memory_usage_returns_cached_value(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a monitor with cached memory=17
    WHEN I call get_memory_usage
    THEN the result is 17.
    """
    m = _build(tmp_path, clock, disk_pct=10.0, mem_pct=17.0)
    assert m.get_memory_usage() == 17.0


def test_force_refresh_resets_expiry(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a monitor with a future expiry
    WHEN I call force_refresh
    THEN the expiry is reset and a fresh report is returned.
    """
    m = _build(tmp_path, clock)
    m._report_expires_at = clock() + 1_000.0
    result = SystemMonitor.force_refresh()
    assert m._report_expires_at < clock() + 1_000.0
    assert isinstance(result, SystemHealth)


# ---------------------------------------------------------------------------
# Property tests
# ---------------------------------------------------------------------------


@settings(max_examples=200, deadline=None)
@given(
    disk=st.floats(min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False),
)
def test_disk_state_band(disk: float) -> None:
    """GIVEN any disk percentage
    WHEN I evaluate state
    THEN the state class matches the documented band.
    """
    state, _ = evaluate_system_health(
        disk_pct=disk,
        mem_pct=0.0,
        now=100.0,
        cooldown_until=0.0,
        disk_warn=DISK_THRESHOLD_WARN,
        disk_critical=DISK_THRESHOLD_CRITICAL,
        disk_blocked=DISK_THRESHOLD_BLOCKED,
    )
    if disk >= DISK_THRESHOLD_BLOCKED:
        assert isinstance(state, BlockedState)
        assert state.resource == BlockedResource.DISK
    elif disk >= DISK_THRESHOLD_WARN:
        assert isinstance(state, DegradedState)
    else:
        assert isinstance(state, HealthyState)


@settings(max_examples=200, deadline=None)
@given(
    mem=st.floats(min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False),
)
def test_memory_state_band(mem: float) -> None:
    """GIVEN any memory percentage
    WHEN I evaluate state
    THEN the state class matches the documented band.
    """
    state, _ = evaluate_system_health(
        disk_pct=0.0,
        mem_pct=mem,
        now=100.0,
        cooldown_until=0.0,
        mem_warn=MEMORY_THRESHOLD_WARN,
        mem_blocked=MEMORY_THRESHOLD_BLOCKED,
    )
    if mem >= MEMORY_THRESHOLD_BLOCKED:
        assert isinstance(state, BlockedState)
        assert state.resource == BlockedResource.MEMORY
    elif mem >= MEMORY_THRESHOLD_WARN:
        assert isinstance(state, DegradedState)
    else:
        assert isinstance(state, HealthyState)


@settings(max_examples=200, deadline=None)
@given(
    disk=st.floats(min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False),
    mem=st.floats(min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False),
)
def test_predicate_consistency(disk: float, mem: float) -> None:
    """GIVEN any disk/memory pair
    WHEN I evaluate state
    THEN the predicates on the state are internally consistent.
    """
    state, _ = evaluate_system_health(
        disk_pct=disk,
        mem_pct=mem,
        now=100.0,
        cooldown_until=0.0,
    )
    assert isinstance(state, SystemHealthState)
    assert state.can_dispatch is (state.status_name != "blocked")
    assert state.should_throttle is (state.status_name != "healthy")


# ---------------------------------------------------------------------------
# Explicit State Machine tests (SystemHealthState)
# ---------------------------------------------------------------------------


def test_evaluate_system_health_healthy() -> None:
    """GIVEN disk and memory usage below warning limits.
    WHEN system health evaluates.
    THEN the system returns HealthyState with dispatch enabled.
    """
    state, cooldown = evaluate_system_health(
        disk_pct=20.0,
        mem_pct=30.0,
        now=100.0,
        cooldown_until=0.0,
    )
    assert isinstance(state, HealthyState)
    assert state.can_dispatch is True
    assert state.should_throttle is False
    assert state.status_name == "healthy"
    assert cooldown == 0.0


def test_evaluate_system_health_degraded() -> None:
    """GIVEN disk usage above warning limit and below critical.
    WHEN system health evaluates.
    THEN the system returns DegradedState with throttling enabled.
    """
    state, cooldown = evaluate_system_health(
        disk_pct=78.0,
        mem_pct=50.0,
        now=100.0,
        cooldown_until=0.0,
    )
    assert isinstance(state, DegradedState)
    assert state.can_dispatch is True
    assert state.should_throttle is True
    assert state.status_name == "degraded"
    assert len(state.reasons) > 0
    assert cooldown == 0.0


def test_evaluate_system_health_blocked_disk() -> None:
    """GIVEN disk usage above the blocked threshold.
    WHEN system health evaluates.
    THEN the system returns BlockedState for disk and sets cooldown.
    """
    now = 100.0
    state, cooldown = evaluate_system_health(
        disk_pct=96.0,
        mem_pct=50.0,
        now=now,
        cooldown_until=0.0,
        cooldown_duration_secs=300.0,
    )
    assert isinstance(state, BlockedState)
    assert state.resource == BlockedResource.DISK
    assert state.can_dispatch is False
    assert state.should_throttle is True
    assert state.status_name == "blocked"
    assert cooldown == now + 300.0


def test_evaluate_system_health_blocked_memory() -> None:
    """GIVEN memory usage above the blocked threshold.
    WHEN system health evaluates.
    THEN the system returns BlockedState for memory.
    """
    state, cooldown = evaluate_system_health(
        disk_pct=50.0,
        mem_pct=96.0,
        now=100.0,
        cooldown_until=0.0,
    )
    assert isinstance(state, BlockedState)
    assert state.resource == BlockedResource.MEMORY
    assert state.can_dispatch is False
    assert state.should_throttle is True


def test_evaluate_system_health_cooldown_active() -> None:
    """GIVEN an active cooldown timestamp in the future.
    WHEN system health evaluates with normal metrics.
    THEN the system returns BlockedState for cooldown.
    """
    now = 100.0
    cooldown_target = 250.0
    state, cooldown = evaluate_system_health(
        disk_pct=20.0,
        mem_pct=20.0,
        now=now,
        cooldown_until=cooldown_target,
    )
    assert isinstance(state, BlockedState)
    assert state.resource == BlockedResource.DISK_COOLDOWN
    assert state.can_dispatch is False
    assert cooldown == cooldown_target


def test_monitor_state_property(tmp_path: Path, clock: FakeClock) -> None:
    """GIVEN a configured SystemMonitor.
    WHEN the caller accesses the state property.
    THEN the monitor returns the correct SystemHealthState instance.
    """
    # Healthy case
    monitor = _build(tmp_path, clock, disk_pct=20.0, mem_pct=30.0)
    assert isinstance(monitor.state, HealthyState)
    assert monitor.is_disk_blocked() is False
    assert monitor.is_degraded() is False

    # Blocked case
    SystemMonitor.reset_for_testing()
    blocked_monitor = _build(tmp_path, clock, disk_pct=96.0, mem_pct=30.0)
    assert isinstance(blocked_monitor.state, BlockedState)
    assert blocked_monitor.is_disk_blocked() is True
