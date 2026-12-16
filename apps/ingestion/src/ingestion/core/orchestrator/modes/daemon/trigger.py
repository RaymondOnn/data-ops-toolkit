"""Trigger management for job scheduling and execution."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Literal

import msgspec
from loguru import logger
from utils.dates import current_timestamp, parse_timestamp

from ingestion.core.contexts.task import TaskContext, load_context
from ingestion.core.models.task.status import ExecutionStatus
from ingestion.core.models.task.types import TaskIdentity
from ingestion.utils.constants import CONFIG_FILENAME, STRIP_TZ_FOR_DB

if TYPE_CHECKING:
    from datetime import datetime

    from ingestion.core.orchestrator.contracts.state import TaskStateView

LOG = logger


def is_expired(record: "TaskStateView", now: "datetime") -> bool:
    """True if a snapshot task is past its expiration threshold.

    Only snapshot tasks that carry an `expiration_threshold` can expire, and a
    task that has already reached a terminal status never does.
    """
    if not record.is_snapshot or not record.expiration_threshold:
        return False
    if ExecutionStatus(record.status).is_terminal:
        return False
    return now > parse_timestamp(record.expiration_threshold, naive=STRIP_TZ_FOR_DB)


class TriggerDecision(msgspec.Struct):
    """Result of trigger evaluation."""

    action: Literal["trigger", "purge", "wait"]
    reason: str
    record: "TaskStateView"
    context: TaskContext | None = None


class TriggerManager:
    """Evaluates job records to determine trigger or purge actions."""

    def __init__(self, exec_ctx):
        self.exec_ctx = exec_ctx

    def evaluate(self, job_records: Sequence["TaskStateView"]) -> list[TriggerDecision]:
        """Iterates through all pending records and calculates actions."""
        # Check shutdown first
        if self.exec_ctx.stop_at_ts is not None:
            LOG.debug("Shutdown active - skipping trigger evaluation")
            return []

        now = current_timestamp(timezone=self.exec_ctx.app.timezone, naive=STRIP_TZ_FOR_DB)

        decisions = []
        for record in job_records:
            if ExecutionStatus.PENDING.value != record.status:
                continue

            # Check purge conditions (expiry policy)
            if self._should_purge(record, now):
                context = self._try_load_context(record)
                decisions.append(
                    TriggerDecision(
                        action="purge",
                        reason="PURGE_POLICY",
                        record=record,
                        context=context,
                    )
                )
                continue

            # Check trigger conditions
            if self._should_trigger(record, now):
                context = self._try_load_context(record)
                decisions.append(
                    TriggerDecision(
                        action="trigger",
                        reason="READY:DISPATCH",
                        record=record,
                        context=context,
                    )
                )

        return decisions

    def _should_purge(self, record: "TaskStateView", now: "datetime") -> bool:
        """Check if job should be purged based on temporal expiry policies."""
        return is_expired(record, now)

    def _should_trigger(self, record: "TaskStateView", now) -> bool:
        """Check if the job's scheduled time has arrived."""
        scheduled = parse_timestamp(record.scheduled_at, naive=STRIP_TZ_FOR_DB)
        return now >= scheduled

    def _try_load_context(self, record: "TaskStateView") -> TaskContext | None:
        """Load task context from disk.

        if config file, task already triggered before.
        """
        identity = TaskIdentity(
            job_id=record.job_id,
            dataset_id=record.dataset_id,
            partition_date=str(record.partition_date),
            run_id=record.run_id,
        )

        run_path = self.exec_ctx.get_run_path(identity)
        pending_path = (
            self.exec_ctx.workspace.active_path
            / f"{identity.key}:{record.run_id}_{CONFIG_FILENAME}"
        )
        if run_path.exists():
            return load_context(run_path)

        if pending_path.exists():
            with pending_path.open("rb") as f:
                return msgspec.json.decode(f.read(), type=TaskContext)

        # Log ghost tasks without caching complexity
        if record.run_id and self.exec_ctx.get_run_path(identity).exists():
            LOG.warning(f"Ghost task detected: {record.run_id}")

        return None
