"""The circuit-breaker rules, as pure functions.

No clocks, locks, I/O or Ray in here: every function takes the current health
and `now`, and returns the new health. This is the only place the state
machine lives, so it is the only place that needs exhaustive tests.

    CLOSED --(failures >= threshold)--> OPEN
    OPEN --(cooldown elapsed, first caller)--> HALF_OPEN (that caller is the probe)
    HALF_OPEN --(probe succeeds)--> CLOSED
    HALF_OPEN --(probe fails)--> OPEN (cooldown restarts)
    HALF_OPEN --(probe never reports back; cooldown elapses)--> next caller probes
"""

from dataclasses import dataclass, replace
from typing import NamedTuple

from .base import BreakerState


@dataclass(frozen=True)
class BreakerPolicy:
    failure_threshold: int = 3  # consecutive failures before opening
    cooldown_secs: float = 300.0  # how long OPEN lasts; also the probe's time limit
    failure_debounce_secs: float = 5.0  # failures closer together than this count once

    def __post_init__(self) -> None:
        if self.failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if self.cooldown_secs < 0 or self.failure_debounce_secs < 0:
            raise ValueError("durations must be >= 0")


@dataclass(frozen=True)
class BreakerRecord:
    """Defaults describe a healthy, never-seen service."""

    state: BreakerState = BreakerState.CLOSED
    failures: int = 0  # consecutive counted failures
    opened_at: float | None = None  # start of the current OPEN / HALF_OPEN phase
    last_failure_at: float | None = None  # for debouncing


class Admission(NamedTuple):
    health: BreakerRecord
    retry_after: float | None  # None = call allowed; otherwise seconds until a retry


def admit(h: BreakerRecord, now: float, policy: BreakerPolicy) -> Admission:
    """May a call proceed? OPEN and HALF_OPEN follow the same rule: reject until the
    current phase is `cooldown_secs` old, then let exactly one caller through as the probe.
    """
    if h.state is BreakerState.CLOSED:
        return Admission(h, None)
    started = h.opened_at if h.opened_at is not None else float("-inf")
    remaining = policy.cooldown_secs - (now - started)
    if remaining > 0:
        return Admission(h, remaining)
    return Admission(replace(h, state=BreakerState.HALF_OPEN, opened_at=now), None)


def record_success(h: BreakerRecord) -> BreakerRecord:
    if h.state is BreakerState.OPEN:
        return h  # a straggler that started before the trip; it proves nothing
    return BreakerRecord()  # CLOSED: reset the streak. HALF_OPEN: probe passed.


def record_failure(h: BreakerRecord, now: float, policy: BreakerPolicy) -> BreakerRecord:
    if h.state is BreakerState.OPEN:
        return h  # already open; don't extend the cooldown for stragglers
    if h.state is BreakerState.HALF_OPEN:
        return replace(h, state=BreakerState.OPEN, opened_at=now, last_failure_at=now)
    if h.last_failure_at is not None and now - h.last_failure_at < policy.failure_debounce_secs:
        return h
    failures = h.failures + 1
    if failures >= policy.failure_threshold:
        return BreakerRecord(BreakerState.OPEN, failures, opened_at=now, last_failure_at=now)
    return replace(h, failures=failures, last_failure_at=now)
