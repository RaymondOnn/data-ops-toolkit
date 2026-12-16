from typing import Any

from loguru import logger

from ingestion.core.orchestrator.common.cache import TaskCache
from ingestion.core.orchestrator.common.task.types import TaskMetadata
from ingestion.core.orchestrator.contracts.policies import (
    AdmissionPolicy,
    MaintenancePolicy,
)

LOG = logger


class OverwriteAdmission(AdmissionPolicy):
    """Admission policy that ensures a clean slate for manual/triggered runs."""

    def admit(
        self,
        cache: TaskCache,
        lock: Any,
        task_meta: TaskMetadata,
    ) -> bool:
        """Evicts any existing run for the partition and admits the new task.

        Args:
            cache: The task metadata cache.
            lock: Reentrant lock for cache atomicity.
            task_meta: Metadata for the new task, including its identity.

        Returns:
            bool: Always True, as it forcefully admits the task.

        Decision: Forced Re-run logic.
        In Trigger (manual) mode, a user request implies that any previous
        state for that partition (even if currently running or failed)
        should be disregarded in favor of the new command. By inlining
        the eviction pattern and logic, we verify the "Clear-then-Set"
        sequence is atomic within the lock.
        """
        pattern = f"{cache.prefix}:*:{task_meta.run_id}"
        existing_keys = list(cache.client.iterkeys(pattern=pattern))

        with lock:
            for old_key in existing_keys:
                LOG.info(
                    f"Evicting conflicting state key for fresh forced trigger override: {old_key}"
                )
                cache.client.pop(old_key, None)

            # Admit the new task context clean
            cache_key = task_meta.generate_cache_key()
            cache.client.set(cache_key, task_meta)

        return True


class NoOpMaintenance(MaintenancePolicy):
    """Maintenance policy for synchronous (trigger) runs: there is nothing to reclaim.

    The foreground loop owns state transitions and timeouts. Subclassing the
    protocol explicitly satisfies the type checker and inherits its no-op
    `run` and `resume`.
    """
