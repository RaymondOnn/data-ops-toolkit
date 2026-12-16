"""Startup reconciliation between the persisted queue and the hot cache.

The queue and the cache are updated in separate steps, so a crash can leave
them disagreeing:

- Cache says WAITING/RETRY/BLOCKED but the queue has no message. Two windows
  produce this: `admit()` writes the cache entry before `enqueue` pushes, and
  `_apply_outcome_resolution` transitions the cache before re-pushing. The
  task is an orphan and gets re-queued.
- Queue has a message but the cache says DISPATCHED/RUNNING (crash between
  Ray submit and `queue.ack`), or the cache says DISPATCHED/RUNNING with no
  queue message at all (crash mid-run). Whether the worker is still alive
  depends on who else may be running tasks against this cache:
  - `reclaim_in_flight=True` asserts that this process is the only driver, so
    every in-flight entry belongs to a worker that died with the previous
    driver. Each is reset to WAITING and re-queued immediately.
  - Otherwise the entry is left to the periodic zombie sweep, and a queue
    message for it is dropped as a duplicate.
"""

from collections.abc import Iterator
from typing import Any

from loguru import logger
from msgspec import Struct

from ingestion.core.contexts.task import START_STEP_ID
from ingestion.core.models.task import ExecutionStatus
from ingestion.core.orchestrator.common.cache import TaskCache
from ingestion.core.orchestrator.common.task.queue import QueueSnapshot, TaskQueue
from ingestion.core.orchestrator.common.task.timeout import TimeoutMonitor
from ingestion.core.orchestrator.common.task.types import TaskMetadata

LOG = logger

# States in which a task should be sitting in the queue, waiting for dispatch.
QUEUED_STATES = frozenset({ExecutionStatus.WAITING, ExecutionStatus.RETRY, ExecutionStatus.BLOCKED})
# States in which a task has already been handed to a worker.
IN_FLIGHT_STATES = frozenset({ExecutionStatus.DISPATCHED, ExecutionStatus.RUNNING})


class StartupReport(Struct, frozen=True):
    """What `StartupRecovery.run()` found and changed."""

    queued: int = 0  # items resumed from the persisted queue
    orphans_requeued: int = 0  # queued in cache, missing from queue -> pushed back
    duplicates_dropped: int = 0  # in queue but already in flight -> removed from queue
    inflight_reclaimed: int = 0  # in flight when the last driver died -> reset to WAITING
    expired: int = 0  # queued items already past expires_at (reported, not acted on)
    corrupt: int = 0  # unreadable queue payloads
    cleared: int = 0  # queue messages discarded by a fresh start
    cache_evicted: int = 0  # cache entries evicted by a fresh start


class StartupRecovery:
    """Declares persisted work and reconciles queue vs. cache before dispatching."""

    def __init__(
        self,
        queue: TaskQueue,
        cache: TaskCache,
        lock: Any,
        timeout: TimeoutMonitor,
        active_tasks: dict[str, Any],
    ):
        self.queue = queue
        self.cache = cache
        self.lock = lock
        self.timeout = timeout
        self.active_tasks = active_tasks

    def run(self, clear_queue: bool = False, reclaim_in_flight: bool = False) -> StartupReport:
        """Reports what was persisted, then resumes it (or discards it if `clear_queue`).

        Args:
            clear_queue: Discard pending work instead of resuming it.
            reclaim_in_flight: Treat every DISPATCHED/RUNNING cache entry as dead
                and recover it now. Only safe when no other live process drives
                tasks against this cache (see module docstring).
        """
        with self.lock:
            cached = list(self._iter_cached_metadata())
            if clear_queue:
                return self._clear_pending(cached, reclaim_in_flight)
            return self._reconcile(cached, reclaim_in_flight)

    def _reconcile(
        self, cached: list[tuple[str, TaskMetadata]], reclaim_in_flight: bool
    ) -> StartupReport:
        snapshot = self.queue.snapshot()
        LOG.info(f"[STARTUP] Resuming persisted queue: {snapshot.describe()}")
        for job_id, count in sorted(snapshot.by_job.items()):
            LOG.info("[STARTUP] persisted job", job_id=job_id, queued=count)

        meta_by_run = {meta.run_id: meta for _key, meta in cached}
        orphans = self._requeue_orphans(snapshot, meta_by_run)
        if reclaim_in_flight:
            reclaimed, duplicates = self._reclaim_in_flight(snapshot, meta_by_run), 0
        else:
            reclaimed, duplicates = 0, self._drop_in_flight_duplicates(snapshot, meta_by_run)

        if snapshot.expired:
            LOG.warning("[STARTUP] queued tasks are past expires_at", count=snapshot.expired)

        return StartupReport(
            queued=snapshot.total,
            orphans_requeued=orphans,
            duplicates_dropped=duplicates,
            inflight_reclaimed=reclaimed,
            expired=snapshot.expired,
            corrupt=snapshot.corrupt,
        )

    def _requeue_orphans(
        self, snapshot: QueueSnapshot, meta_by_run: dict[str, TaskMetadata]
    ) -> int:
        count = 0
        for run_id, meta in meta_by_run.items():
            status = ExecutionStatus(meta.status)
            if (
                status in QUEUED_STATES
                and run_id not in snapshot.run_ids
                and run_id not in self.active_tasks
            ):
                self.queue.push(meta)
                count += 1
                LOG.warning("[STARTUP] orphaned task re-queued", run_id=run_id, status=status.value)
        return count

    def _reclaim_in_flight(
        self, snapshot: QueueSnapshot, meta_by_run: dict[str, TaskMetadata]
    ) -> int:
        """Resets tasks orphaned mid-run by the previous driver and makes sure they are queued."""
        count = 0
        for run_id, meta in meta_by_run.items():
            if ExecutionStatus(meta.status) not in IN_FLIGHT_STATES or run_id in self.active_tasks:
                continue
            was = ExecutionStatus(meta.status).value
            # Mirrors zombie recovery: resume at the step that was in flight.
            self.cache.transition_state(
                meta,
                next_status=ExecutionStatus.WAITING,
                next_step_id=meta.current_step_id or START_STEP_ID,
                remarks="Reclaimed at startup after an unclean shutdown.",
            )
            # A queue message may already exist (crash between submit and ack).
            if run_id not in snapshot.run_ids:
                self.queue.push(meta)
            count += 1
            LOG.warning("[STARTUP] in-flight task reclaimed", run_id=run_id, was=was)
        return count

    def _drop_in_flight_duplicates(
        self, snapshot: QueueSnapshot, meta_by_run: dict[str, TaskMetadata]
    ) -> int:
        count = 0
        for run_id, msg_id in snapshot.msg_id_by_run_id.items():
            meta = meta_by_run.get(run_id)
            if meta is None or run_id in self.active_tasks:
                continue
            if ExecutionStatus(meta.status) in IN_FLIGHT_STATES and self.queue.pop_by_key(msg_id):
                self.queue.ack(msg_id)
                count += 1
                LOG.warning(
                    "[STARTUP] stale queue entry dropped (task already in flight)",
                    run_id=run_id,
                )
        return count

    def _clear_pending(
        self, cached: list[tuple[str, TaskMetadata]], reclaim_in_flight: bool
    ) -> StartupReport:
        """Discards queued work and the cache entries that mirror it.

        Clearing only the queue would leave WAITING/RETRY/BLOCKED entries in the
        cache that a later reconcile would treat as orphans. In-flight entries
        are evicted too when `reclaim_in_flight` says they are dead; otherwise
        they are left for the periodic zombie sweep.
        """
        evict_states = QUEUED_STATES | IN_FLIGHT_STATES if reclaim_in_flight else QUEUED_STATES
        before = self.queue.snapshot()
        LOG.warning(f"[STARTUP] Fresh start requested, discarding: {before.describe()}")
        discarded = self.queue.clear()

        evicted = 0
        for key, meta in cached:
            if (
                ExecutionStatus(meta.status) in evict_states
                and meta.run_id not in self.active_tasks
            ):
                self.timeout.release_dataset_cache(meta.run_id, meta.dataset_id)
                self.cache.pop(key, None)
                evicted += 1

        LOG.warning(
            "[STARTUP] Fresh start complete",
            queue_discarded=len(discarded),
            cache_evicted=evicted,
        )
        return StartupReport(cleared=len(discarded), cache_evicted=evicted)

    def _iter_cached_metadata(self) -> Iterator[tuple[str, TaskMetadata]]:
        """Yields (cache_key, TaskMetadata) for every readable hot-cache entry."""
        for key in self.cache.find("*"):
            try:
                yield key, self.cache.get(key)
            except Exception:
                LOG.exception("[STARTUP] skipping unreadable cache entry", key=str(key))
