"""Dispatch readiness gating for queued tasks."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from loguru import logger
from utils.dates import seconds_diff

from ingestion.core.activities.contracts.activity import disk_free_activities
from ingestion.core.models.task import ExecutionStatus
from ingestion.services.connectors.factory import ServiceFactory

if TYPE_CHECKING:
    from ingestion.core.orchestrator.common.task.timeout import TimeoutMonitor
    from ingestion.core.orchestrator.common.task.types import TaskMetadata
    from ingestion.services.health import SystemMonitor

LOG = logger

PROBE_RETRY_SECS = 60


class ReadinessChecker:
    """Decides whether a queued task may be dispatched right now.

    `is_ready` is a pure predicate: it never mutates the metadata it inspects.
    The only state held here is the probe cooldown, which throttles repeated
    connectivity probes against a service that is still down.
    """

    def __init__(self, system: SystemMonitor, timeout: TimeoutMonitor, service_breakers: Any):
        self.system = system
        self.timeout = timeout
        self.service_breakers = service_breakers
        # Decision: Probing Cooldown. Keyed by "service:target"; only failures are throttled.
        self._next_probe_at: dict[str, float] = {}

    def is_ready(self, meta: TaskMetadata, now_ts: float) -> bool:
        """True if the task can be dispatched at `now_ts`."""
        if not self._disk_allows(meta):
            return False

        self._warn_if_overdue(meta, now_ts)

        if ExecutionStatus(meta.status) not in (ExecutionStatus.RETRY, ExecutionStatus.BLOCKED):
            return True

        if self._backoff_pending(meta, now_ts):
            return False

        # BLOCKED by an outage: also require the dependency to be reachable again.
        return self._service_has_recovered(meta) if meta.blocked_by else True

    def _disk_allows(self, meta: TaskMetadata) -> bool:
        # Under disk pressure only disk-light tasks may run.
        if meta.current_stage not in disk_free_activities() and self.system.is_disk_blocked():
            LOG.warning("Blocked disk-intensive task due to disk pressure", run_id=meta.run_id)
            return False
        return True

    def _warn_if_overdue(self, meta: TaskMetadata, now_ts: float) -> None:
        """SCHEDULE_TO_START breach is a warning, not a failure."""
        elapsed = now_ts - meta.scheduled_at
        threshold = self.timeout.get_schedule_warning_threshold(meta.current_step_id)
        if elapsed > threshold:
            LOG.warning(
                "Task exceeded SCHEDULE_TO_START threshold",
                run_id=meta.run_id,
                step=meta.current_step_id,
                waited_seconds=elapsed,
                threshold_seconds=threshold,
            )

    @staticmethod
    def _backoff_pending(meta: TaskMetadata, now_ts: float) -> bool:
        """True while `next_attempt_ts` is still in the future."""
        # seconds_diff(a, b) is a - b, so a positive value means the retry time hasn't arrived.
        if meta.next_attempt_ts and seconds_diff(meta.next_attempt_ts, now_ts) > 0:
            LOG.debug("Task is backing off", run_id=meta.run_id, status=str(meta.status))
            return True
        return False

    def _service_has_recovered(self, meta: TaskMetadata) -> bool:
        """True when the source this task is blocked on can be read again."""
        svc_name = meta.blocked_by
        if not svc_name:
            return True
        if svc_name == "DISK_PRESSURE":
            return not self.system.is_disk_blocked()

        config = meta.current_step.config
        target = getattr(config, "resource", None)
        key = f"{svc_name}:{target or ''}"

        now = time.monotonic()
        if now < self._next_probe_at.get(key, 0.0):
            return False

        try:
            conn_config = getattr(config, "connection", None)
            if not conn_config:
                LOG.warning(f"No connection config to probe {svc_name}")
            elif ServiceFactory.get(role=None, **conn_config).probe(target=target):
                self.service_breakers.reset_breaker(svc_name)
                return True
        except Exception as e:
            LOG.warning(f"Probe error for {svc_name}: {e}")

        self._next_probe_at[key] = now + PROBE_RETRY_SECS
        return False
