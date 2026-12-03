from enum import StrEnum

from msgspec import Struct


class BlockedResource(StrEnum):
    DISK = "DISK"
    MEMORY = "MEMORY"
    DISK_COOLDOWN = "DISK_COOLDOWN"


class HealthyState(Struct, frozen=True, kw_only=True, tag="healthy", tag_field="status"):
    disk_usage_pct: float
    memory_usage_pct: float

    @property
    def can_dispatch(self) -> bool:
        return True

    @property
    def should_throttle(self) -> bool:
        return False

    @property
    def status_name(self) -> str:
        return "healthy"


class DegradedState(Struct, frozen=True, kw_only=True, tag="degraded", tag_field="status"):
    disk_usage_pct: float
    memory_usage_pct: float
    reasons: tuple[str, ...]

    @property
    def can_dispatch(self) -> bool:
        return True

    @property
    def should_throttle(self) -> bool:
        return True

    @property
    def status_name(self) -> str:
        return "degraded"


class BlockedState(Struct, frozen=True, kw_only=True, tag="blocked", tag_field="status"):
    disk_usage_pct: float
    memory_usage_pct: float
    resource: BlockedResource
    cooldown_until: float | None = None

    @property
    def can_dispatch(self) -> bool:
        return False

    @property
    def should_throttle(self) -> bool:
        return True

    @property
    def status_name(self) -> str:
        return "blocked"


SystemHealthState = HealthyState | DegradedState | BlockedState


def evaluate_system_health(
    *,
    disk_pct: float,
    mem_pct: float,
    now: float,
    cooldown_until: float = 0.0,
    cooldown_duration_secs: float = 300.0,
    disk_warn: float = 75.0,
    disk_critical: float = 85.0,
    disk_blocked: float = 95.0,
    mem_warn: float = 80.0,
    mem_blocked: float = 95.0,
) -> tuple[SystemHealthState, float]:
    """Evaluate system metrics into an explicit SystemHealthState.

    Follows the ASD-STE100 and state machine standards in GEMINI.md.

    Args:
        disk_pct: Current disk usage percentage.
        mem_pct: Current memory usage percentage.
        now: Current wall-clock or monotonic timestamp.
        cooldown_until: Active disk cooldown expiration timestamp.
        cooldown_duration_secs: Cooldown duration to apply when critical disk is hit.
        disk_warn: Disk warning threshold.
        disk_critical: Disk critical threshold (arms cooldown).
        disk_blocked: Disk blocked threshold.
        mem_warn: Memory warning threshold.
        mem_blocked: Memory blocked threshold.

    Returns:
        tuple[SystemHealthState, float]: The evaluated health state and updated cooldown timestamp.
    """
    # 1. Active cooldown check
    if now < cooldown_until:
        return (
            BlockedState(
                disk_usage_pct=disk_pct,
                memory_usage_pct=mem_pct,
                resource=BlockedResource.DISK_COOLDOWN,
                cooldown_until=cooldown_until,
            ),
            cooldown_until,
        )

    # 2. Hard blocked thresholds
    if disk_pct >= disk_blocked:
        new_cooldown = now + cooldown_duration_secs
        return (
            BlockedState(
                disk_usage_pct=disk_pct,
                memory_usage_pct=mem_pct,
                resource=BlockedResource.DISK,
                cooldown_until=new_cooldown,
            ),
            new_cooldown,
        )

    if mem_pct >= mem_blocked:
        return (
            BlockedState(
                disk_usage_pct=disk_pct,
                memory_usage_pct=mem_pct,
                resource=BlockedResource.MEMORY,
                cooldown_until=None,
            ),
            cooldown_until,
        )

    # 3. Degraded thresholds
    reasons: list[str] = []
    if disk_pct >= disk_warn:
        reasons.append(f"Disk pressure elevated ({disk_pct:.1f}%)")
    if mem_pct >= mem_warn:
        reasons.append(f"Memory pressure elevated ({mem_pct:.1f}%)")

    # If disk usage reached critical, arm the cooldown for future ticks
    new_cooldown = now + cooldown_duration_secs if disk_pct >= disk_critical else cooldown_until

    if reasons:
        return (
            DegradedState(
                disk_usage_pct=disk_pct,
                memory_usage_pct=mem_pct,
                reasons=tuple(reasons),
            ),
            new_cooldown,
        )

    return (
        HealthyState(
            disk_usage_pct=disk_pct,
            memory_usage_pct=mem_pct,
        ),
        cooldown_until,
    )
