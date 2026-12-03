# system.py
"""System health monitoring and management."""

import time
from collections.abc import Callable
from pathlib import Path
from typing import ClassVar

import msgspec
import psutil
from loguru import logger
from metaclasses.singleton import Singleton

from .types import (
    BlockedResource,
    BlockedState,
    DegradedState,
    HealthyState,
    SystemHealthState,
    evaluate_system_health,
)

LOG = logger

# Thresholds
DISK_THRESHOLD_WARN = 75.0
DISK_THRESHOLD_CRITICAL = 85.0
DISK_THRESHOLD_BLOCKED = 95.0
MEMORY_THRESHOLD_WARN = 80.0
MEMORY_THRESHOLD_BLOCKED = 95.0

DiskUsageFn = Callable[[Path], float]
VitalsFn = Callable[[], dict]
Clock = Callable[[], float]


def get_disk_usage(path: Path) -> float:
    """Get disk usage percentage for a given path."""
    try:
        usage = psutil.disk_usage(str(path))
        return usage.percent
    except Exception:
        return 0.0


def get_system_vitals() -> dict:
    """Get system vitals including memory percentage."""
    try:
        mem = psutil.virtual_memory()
        return {"mem_pct": mem.percent, "cpu_pct": psutil.cpu_percent(interval=0.1)}
    except Exception:
        return {"mem_pct": 0.0, "cpu_pct": 0.0}


class SystemHealth(msgspec.Struct):
    """Current system health snapshot.

    ``state`` is the single source of truth for dispatch and throttle
    decisions. The raw percentages are retained for logging and alerting.
    """

    disk_usage_pct: float
    memory_usage_pct: float
    state: SystemHealthState

    @property
    def status_name(self) -> str:
        """Name of the current state ('healthy' | 'degraded' | 'blocked')."""
        return self.state.status_name

    def message(self) -> str:
        """Generate human-readable health message."""
        head = (
            f"System {self.state.status_name} "
            f"(disk: {self.disk_usage_pct:.1f}%, memory: {self.memory_usage_pct:.1f}%)"
        )
        match self.state:
            case DegradedState(reasons=reasons):
                return f"{head} - {'; '.join(reasons)}"
            case BlockedState(resource=resource, cooldown_until=until):
                suffix = f"; cooldown until {until:.0f}" if until else ""
                return f"{head} - blocked by {resource.value}{suffix}"
            case _:
                return head


class SystemMonitor(Singleton):
    """System health monitoring singleton.

    Collaborators are injected at construction so tests can supply
    deterministic disk usage, vitals, and clock without monkeypatch.
    """

    _report_ttl_secs: ClassVar[float] = 10.0
    _cooldown_secs: ClassVar[float] = 300.0

    def __init__(
        self,
        workspace_dir: Path,
        *,
        disk_usage: DiskUsageFn | None = None,
        vitals: VitalsFn | None = None,
        clock: Clock | None = None,
    ) -> None:
        if getattr(self, "_initialized", False):
            return
        self.workspace_dir = Path(workspace_dir)
        self._disk_usage = disk_usage or get_disk_usage
        self._vitals = vitals or get_system_vitals
        self._clock: Clock = clock or time.time
        self._report: SystemHealth | None = None
        self._report_expires_at: float = 0.0
        self._disk_blocked_until: float = 0.0
        self._initialized: bool = True
        self.check()

    @property
    def report(self) -> SystemHealth:
        """Lazy-loaded report property that refreshes automatically if expired."""
        now = self._clock()
        if self._report is None or now >= self._report_expires_at:
            return self.check()
        return self._report

    def check(self) -> SystemHealth:
        """Check system health and cache the result."""
        try:
            now = self._clock()
            mem_pct = self._vitals().get("mem_pct", 0.0)
            disk_pct = self._disk_usage(self.workspace_dir)

            state, self._disk_blocked_until = evaluate_system_health(
                disk_pct=disk_pct,
                mem_pct=mem_pct,
                now=now,
                cooldown_until=self._disk_blocked_until,
                cooldown_duration_secs=self._cooldown_secs,
                disk_warn=DISK_THRESHOLD_WARN,
                disk_critical=DISK_THRESHOLD_CRITICAL,
                disk_blocked=DISK_THRESHOLD_BLOCKED,
                mem_warn=MEMORY_THRESHOLD_WARN,
                mem_blocked=MEMORY_THRESHOLD_BLOCKED,
            )

            report = SystemHealth(
                disk_usage_pct=disk_pct,
                memory_usage_pct=mem_pct,
                state=state,
            )
            self._report = report
            self._report_expires_at = now + self._report_ttl_secs

            self._log_state(state)
            return report

        except Exception:
            LOG.exception("Failed to compile system health diagnostic check")
            return SystemHealth(
                disk_usage_pct=0.0,
                memory_usage_pct=0.0,
                state=HealthyState(disk_usage_pct=0.0, memory_usage_pct=0.0),
            )

    def _log_state(self, state: SystemHealthState) -> None:
        """Emit a single log line describing the current state.

        Degraded logs at CRITICAL when disk is at or above the critical
        threshold (i.e. the cooldown was just armed this tick), WARNING
        otherwise. Blocked always logs at CRITICAL, except for the
        DISK_COOLDOWN recovery window, which logs at WARNING.
        """
        match state:
            case BlockedState(resource=resource, cooldown_until=until):
                line = (
                    f"System BLOCKED by {resource.value} "
                    f"(disk: {state.disk_usage_pct:.1f}%, "
                    f"memory: {state.memory_usage_pct:.1f}%)"
                )
                if until:
                    line += f"; cooldown until {until:.0f}"
                # DISK_COOLDOWN is the recovery window, not a fresh hit.
                level = LOG.warning if resource is BlockedResource.DISK_COOLDOWN else LOG.critical
                level(line)

            case DegradedState(reasons=reasons):
                line = (
                    f"System degraded (disk: {state.disk_usage_pct:.1f}%, "
                    f"memory: {state.memory_usage_pct:.1f}%): {'; '.join(reasons)}"
                )
                if state.disk_usage_pct >= DISK_THRESHOLD_CRITICAL:
                    LOG.critical(
                        f"{line} — disk critical threshold reached, "
                        f"cooldown armed for {self._cooldown_secs:.0f}s"
                    )
                else:
                    LOG.warning(line)

    @property
    def state(self) -> SystemHealthState:
        """Returns the current strongly-typed SystemHealthState."""
        report = self.report
        now = self._clock()
        health_state, self._disk_blocked_until = evaluate_system_health(
            disk_pct=report.disk_usage_pct,
            mem_pct=report.memory_usage_pct,
            now=now,
            cooldown_until=self._disk_blocked_until,
            cooldown_duration_secs=self._cooldown_secs,
            disk_warn=DISK_THRESHOLD_WARN,
            disk_critical=DISK_THRESHOLD_CRITICAL,
            disk_blocked=DISK_THRESHOLD_BLOCKED,
            mem_warn=MEMORY_THRESHOLD_WARN,
            mem_blocked=MEMORY_THRESHOLD_BLOCKED,
        )
        return health_state

    def is_disk_blocked(self) -> bool:
        """Check if disk is currently blocked."""
        match self.state:
            case BlockedState(resource=BlockedResource.DISK | BlockedResource.DISK_COOLDOWN):
                return True
            case _:
                return False

    def is_memory_blocked(self) -> bool:
        """Check if memory is currently blocked."""
        match self.state:
            case BlockedState(resource=BlockedResource.MEMORY):
                return True
            case _:
                return False

    def is_degraded(self) -> bool:
        """Check if system is degraded."""
        match self.state:
            case DegradedState():
                return True
            case _:
                return False

    def get_disk_usage(self) -> float | None:
        """Get current disk usage percentage."""
        if self._report is None:
            return None
        return self._report.disk_usage_pct

    def get_memory_usage(self) -> float | None:
        """Get current memory usage percentage."""
        if self._report is None:
            return None
        return self._report.memory_usage_pct

    @classmethod
    def force_refresh(cls) -> SystemHealth | None:
        """Bypasses active cache intervals to force an immediate raw device check."""
        inst = cls.instance()
        if inst is not None:
            inst._report_expires_at = 0.0
            return inst.report
        return None

    @classmethod
    def reset_for_testing(cls) -> None:
        """Clear the cached instance. For tests only."""
        if hasattr(cls, "_instances"):
            cls._instances.pop(cls, None)
