# 127 -> 107
import time
from collections import Counter
from collections.abc import Generator

import msgspec
from loguru import logger
from msgspec import Struct, field
from queues.priority.factory import QueueFactory

from ingestion.core.activities.types import ActivityType
from ingestion.core.models.task import ExecutionStatus
from ingestion.core.orchestrator.common.task.types import TaskMetadata

LOG = logger

STAGES_PRIORITY: dict[ActivityType, int] = {
    ActivityType.PUBLISH: 80,
    ActivityType.WRITE: 60,
    ActivityType.TRANSFORM: 40,
    ActivityType.EXTRACT: 20,
    ActivityType.START: 10,
}

# Internal weights to prioritize status within the same stage.
STATUS_WEIGHTS: dict[ExecutionStatus, int] = {
    ExecutionStatus.RETRY: 0,  # Highest: Finish what we started
    ExecutionStatus.WAITING: 3,  # Baseline: New work
    ExecutionStatus.BLOCKED: 5,  # High: Clear backlogs after service recovery
}


class QueueSnapshot(Struct, frozen=True):
    """Point-in-time view of what is persisted in the queue.

    Built by `TaskQueue.snapshot()` for startup reporting and reconciliation.
    """

    by_state: dict[tuple[str, str], int] = field(default_factory=dict)  # (stage, status) -> count
    by_job: dict[str, int] = field(default_factory=dict)
    msg_id_by_run_id: dict[str, str] = field(default_factory=dict)
    oldest_scheduled_at: float | None = None
    expired: int = 0  # items whose expires_at has already passed
    corrupt: int = 0  # payloads that could not be decoded

    @property
    def total(self) -> int:
        return sum(self.by_state.values())

    @property
    def run_ids(self) -> frozenset[str]:
        return frozenset(self.msg_id_by_run_id)

    def describe(self, now: float | None = None) -> str:
        """One-line, human-readable summary for startup logs."""
        if self.total == 0 and self.corrupt == 0:
            return "queue is empty"

        by_status: Counter[str] = Counter()
        for (_stage, status), count in self.by_state.items():
            by_status[status] += count
        statuses = ", ".join(f"{status}={n}" for status, n in sorted(by_status.items()))

        parts = [f"{self.total} queued ({statuses}) across {len(self.by_job)} job(s)"]
        if self.oldest_scheduled_at is not None:
            age_h = ((now or time.time()) - self.oldest_scheduled_at) / 3600
            parts.append(f"oldest scheduled {age_h:.1f}h ago")
        if self.expired:
            parts.append(f"{self.expired} past expires_at")
        if self.corrupt:
            parts.append(f"{self.corrupt} unreadable")
        return "; ".join(parts)


class TaskQueue:
    """Persistent priority queue for task orchestration using FlashQ."""

    def __init__(self, queue_config):
        """Initializes the queue with a dedicated SQLite database.

        Args:
            queue_config: Configuration dictionary for the queue backend.

        Decision: Dedicated Queue Backend.
        Each orchestrator instance uses its own SQLite database for task queuing,
        ensuring isolation and preventing cross-job interference.
        """
        self.backend = QueueFactory.create(**queue_config)

    def is_empty(self) -> bool:
        """Check if the queue has any pending tasks."""
        return self.backend.size() == 0

    @staticmethod
    def calculate_priority(metadata: TaskMetadata) -> int:
        """Calculates the effective priority of a task based on its stage and status.

        Args:
            metadata: The TaskMetadata object containing stage and status.

        Returns:
            An integer priority value where lower numbers indicate higher priority.
        """
        base = STAGES_PRIORITY.get(ActivityType(metadata.current_stage), 0)
        bonus = STATUS_WEIGHTS.get(ExecutionStatus(metadata.status), 0)
        return max(0, min(255, 255 - (base + bonus)))

    def push(
        self,
        meta: TaskMetadata,
    ):
        """Pushes a task onto the queue with calculated priority."""
        priority = self.calculate_priority(meta)
        self.backend.push(
            data=msgspec.json.encode(meta),
            priority=priority,
            group=meta.job_id,
            # metadata={"run_id": meta.run_id},
        )
        LOG.trace("[DISPATCH] queue push success", run_id=meta.run_id, priority=priority)

    def pop(self, visibility_timeout: int = 300) -> tuple[str, TaskMetadata] | None:
        """Pops the highest priority task from the queue."""
        LOG.trace(
            "[DISPATCH] queue pop",
            visibility_timeout=visibility_timeout,
            queue_size=self.backend.size(),
        )
        item = self.backend.pop()
        if not item:
            return None
        msg_id = item.id
        metadata: TaskMetadata = msgspec.json.decode(item.data, type=TaskMetadata)
        return msg_id, metadata

    def pop_by_key(self, msg_id: str) -> tuple[str, TaskMetadata] | None:
        """Selectively pops a specific message from the underlying database layout."""
        msg = self.backend.pop_by_key(msg_id)
        if not msg:
            return None
        metadata: TaskMetadata = msgspec.json.decode(msg.data, type=TaskMetadata)
        return msg.id, metadata

    def ack(self, msg_id: str):
        """Acknowledges successful completion of a task message."""
        self.backend.ack(msg_id)
        LOG.trace("[DISPATCH] queue ack success", msg_id=msg_id)

    def items(self) -> Generator[tuple[str, TaskMetadata], None, None]:
        """Iterates over the backend items and yields strictly decoded TaskMetadata instances."""
        for key, value in self.backend.items():
            try:
                yield key, TaskMetadata.from_raw_cache(value)
            except Exception:
                # Gracefully swallow individual corrupt item parsing exceptions
                # so a single invalid payload doesn't brick your manager health loop
                LOG.exception("")
                continue

    def snapshot(self) -> QueueSnapshot:
        """Builds a read-only summary of everything currently persisted.

        Unlike `items()`, unreadable payloads are counted rather than silently
        skipped, so startup can report them.
        """
        now = time.time()
        by_state: Counter[tuple[str, str]] = Counter()
        by_job: Counter[str] = Counter()
        msg_id_by_run_id: dict[str, str] = {}
        oldest: float | None = None
        expired = 0
        corrupt = 0

        for msg_id, raw in self.backend.items():
            try:
                meta = TaskMetadata.from_raw_cache(raw)
                state = (
                    str(ActivityType(meta.current_stage).value),
                    str(ExecutionStatus(meta.status).value),
                )
            except Exception:
                corrupt += 1
                LOG.warning("[STARTUP] unreadable queue payload", msg_id=msg_id)
                continue

            by_state[state] += 1
            by_job[meta.job_id] += 1
            msg_id_by_run_id[meta.run_id] = msg_id
            if meta.scheduled_at is not None:
                oldest = meta.scheduled_at if oldest is None else min(oldest, meta.scheduled_at)
            if meta.expires_at is not None and meta.expires_at < now:
                expired += 1

        return QueueSnapshot(
            by_state=dict(by_state),
            by_job=dict(by_job),
            msg_id_by_run_id=msg_id_by_run_id,
            oldest_scheduled_at=oldest,
            expired=expired,
            corrupt=corrupt,
        )

    def clear(self) -> list[str]:
        """Discards every queued message, including unreadable ones.

        Returns:
            The run_ids of the discarded tasks, so the caller can evict the
            matching cache entries. Unreadable payloads are dropped but cannot
            be listed.
        """
        discarded: list[str] = []
        # Materialize first: we mutate the backend while walking it.
        for msg_id, _raw in list(self.backend.items()):
            msg = self.backend.pop_by_key(msg_id)
            if not msg:
                continue
            try:
                discarded.append(msgspec.json.decode(msg.data, type=TaskMetadata).run_id)
            except Exception:
                LOG.warning("[STARTUP] discarded unreadable queue payload", msg_id=msg_id)
            try:
                # dispatch() acks after pop_by_key, so mirror that here.
                self.backend.ack(msg.id)
            except Exception:
                LOG.debug("[STARTUP] ack after clear not needed", msg_id=msg_id)
        LOG.warning("[STARTUP] queue cleared", discarded=len(discarded))
        return discarded

    def peek(self) -> tuple[str, TaskMetadata] | None:
        """Peeks at the highest priority task at the head of the queue without pulling it off.

        Returns:
            A tuple of (msg_id, TaskMetadata) if an item exists, otherwise None.
        """
        # FlashQ backend supports a peek method returning the raw (msg_id, payload) tuple
        item = self.backend.peek()
        if not item:
            return None

        msg_id, raw_payload = item

        # Parse cleanly into the strongly typed TaskMetadata model using the same logic as pop()
        metadata = msgspec.json.decode(raw_payload, type=TaskMetadata)
        return msg_id, metadata
