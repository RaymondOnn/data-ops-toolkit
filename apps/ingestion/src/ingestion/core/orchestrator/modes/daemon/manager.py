import time
from pathlib import Path
from typing import Any

import ray
from loguru import logger

from ingestion.core.contexts.execution import ExecutionContext
from ingestion.core.contexts.task import START_STEP_ID
from ingestion.core.models.task import (
    ExecutionStatus,
)
from ingestion.core.orchestrator.common.cache import TaskCache
from ingestion.core.orchestrator.common.task.types import TaskMetadata
from ingestion.core.orchestrator.contracts.policies import (
    AdmissionPolicy,
    MaintenancePolicy,
)
from ingestion.utils.common import find_path
from ingestion.utils.constants import CACHE_TASK_NAMESPACE, MANIFEST_FILENAME

LOG = logger

# A task is only a zombie once both its heartbeat and its manifest have been silent this long.
ZOMBIE_GRACE_SECS = 300


class DenyDuplicateAdmission(AdmissionPolicy):
    """Admission policy that prevents overlapping runs for the same partition."""

    def admit(
        self,
        cache: TaskCache,
        lock: Any,
        task_meta: TaskMetadata,
    ) -> bool:
        """Validates and admits a task if no active run for the partition exists.

        Args:
            cache: The task metadata cache backend.
            lock: Reentrant lock for cache atomicity.
            task_meta: Metadata for the new task, including its identity.

        Returns:
            bool: True if the task was admitted, False if rejected.

        Decision: Partition Isolation.
        By checking for existing keys matching the task identifier before
        admission, we prevent race conditions where multiple instances of
        the same job/partition might try to execute simultaneously.
        Inlining the helper logic ensures the 'Check-then-Set' operation
        is clear and remains atomic under the provided lock.
        """
        # Query across active lifecycle milestones (WAITING, DISPATCHED, RUNNING, BLOCKED, RETRY)
        active_statuses = [
            ExecutionStatus.WAITING.value,
            ExecutionStatus.DISPATCHED.value,
            ExecutionStatus.RUNNING.value,
            ExecutionStatus.BLOCKED.value,
            ExecutionStatus.RETRY.value,
        ]

        # Check if this specific partition identity is already present in any active state
        for status in active_statuses:
            # Build search pattern using the domain prefix configuration layout
            pattern = (
                f"{CACHE_TASK_NAMESPACE}:{task_meta.current_step_id}:{status}:{task_meta.run_id}"
            )
            if cache.client.exists(pattern):
                LOG.warning(
                    f"Admission denied. Duplicate active task found for run: {task_meta.run_id}"
                )
                return False

        with lock:
            # Safe entry allocation using the modern structure
            target_key = task_meta.generate_cache_key()
            cache.client.set(target_key, task_meta)

        return True


def is_zombie(
    metadata: TaskMetadata,
    active_tasks: dict[str, ray.ObjectRef],
    exec_ctx: ExecutionContext,
) -> bool:
    """True if a DISPATCHED/RUNNING task has silently died.

    A task this process still holds a Ray handle for is never a zombie: if the
    worker finished or crashed, the completion processor sees the finished ref
    and resolves it. Flagging it here would race that path and re-queue a task
    whose completion is about to be applied.

    Otherwise the task must have been silent on both channels:
    1. its heartbeat is older than ZOMBIE_GRACE_SECS, and
    2. its manifest has not been modified within ZOMBIE_GRACE_SECS.
    """
    if metadata.run_id in active_tasks:
        return False

    if time.time() - metadata.last_hb < ZOMBIE_GRACE_SECS:
        return False

    run_path = find_path(exec_ctx.workspace.active_path, metadata.run_id)
    if run_path and _manifest_is_recent(run_path):
        return False

    LOG.warning(f"Zombie task detected: {metadata.run_id}")
    return True


def _manifest_is_recent(run_path: Path) -> bool:
    manifest = run_path / MANIFEST_FILENAME
    return manifest.exists() and time.time() - manifest.stat().st_mtime < ZOMBIE_GRACE_SECS


class ProactiveMaintenance(MaintenancePolicy):
    """Maintenance policy for the Always-On mode that detects and recovers
    stalled tasks.
    """

    def run(
        self,
        cache: TaskCache,  # TaskCache instance
        lock: Any,  # Threading lock
        active_tasks: dict[str, ray.ObjectRef],  # TaskManager._dispatched_tasks reference
        exec_ctx: ExecutionContext,
    ) -> list[TaskMetadata] | None:
        """Runs a self-healing iteration over active cache allocations.

        Identifies stuck or orphaned DISPATCHED/RUNNING states and reconciles them
        against live cluster futures to clear zombie pipelines.
        """
        # 1. Scan the hot cache for workloads currently in progress
        active_patterns = [
            f"{CACHE_TASK_NAMESPACE}:*:{ExecutionStatus.DISPATCHED.value}:*",
            f"{CACHE_TASK_NAMESPACE}:*:{ExecutionStatus.RUNNING.value}:*",
        ]

        keys_to_evaluate = []
        for pattern in active_patterns:
            keys_to_evaluate.extend(list(cache.client.iterkeys(pattern=pattern)))

        if not keys_to_evaluate:
            return None

        recovered_tasks = []

        # 2. Reconcile cache keys against physical cluster handles
        for cache_key in keys_to_evaluate:
            metadata = cache.get(cache_key)
            if not metadata:
                continue

            if is_zombie(metadata, active_tasks, exec_ctx):
                LOG.warning(f"Recovery triggered for zombie task: {metadata.run_id}")

                with lock:
                    # Determine where this task should resume
                    resume_step_id = metadata.current_step_id or START_STEP_ID

                    # Update metadata context fields safely
                    metadata.status = ExecutionStatus.WAITING.value
                    metadata.current_step_id = resume_step_id

                    # Leverage TaskCache.transition_state to rotate keys cleanly
                    # This removes the old DISPATCHED/RUNNING key and writes a clean WAITING record
                    cache.transition_state(
                        metadata=metadata,
                        next_status=ExecutionStatus.WAITING,
                        next_step_id=resume_step_id,
                    )

                # Return the recovered task so the daemon engine knows to queue it
                recovered_tasks.append(metadata)

        return recovered_tasks if recovered_tasks else None

    def resume(
        self,
        cache: TaskCache,
        lock: Any,
        run_id: str,
        from_step: str | None = None,
    ) -> bool:
        """Manually recovers/resumes a targeted task by run_id."""
        cache_keys = list(cache.find(pattern=f"*:*:{run_id}"))
        if not cache_keys:
            return False

        key = cache_keys[0]
        metadata = cache.get(key)
        resume_step_id = from_step or metadata.current_step_id

        with lock:
            cache.transition_state(
                metadata=metadata,
                next_status=ExecutionStatus.WAITING,
                next_step_id=resume_step_id,
                rollback_history={},
                retry_count=0,
                remarks=f"Manual Resume requested. Target stage: {resume_step_id}.",
            )
        return True
