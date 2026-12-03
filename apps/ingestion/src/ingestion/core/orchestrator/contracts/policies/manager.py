from typing import Any, Protocol, runtime_checkable

import ray
from ingestion.core.contexts.execution import ExecutionContext
from ingestion.core.orchestrator.common.cache import TaskCache
from ingestion.core.orchestrator.common.task.types import TaskMetadata
from loguru import logger

LOG = logger


@runtime_checkable
class AdmissionPolicy(Protocol):
    """Determines if a task can enter the execution cache."""

    def admit(
        self,
        cache: TaskCache,
        lock: Any,
        task_meta: TaskMetadata,
    ) -> bool:
        """Return True if task can be admitted, False otherwise."""
        ...


@runtime_checkable
class MaintenancePolicy(Protocol):
    """Handles background system health and task recovery."""

    def run(
        self,
        cache: TaskCache,
        lock: Any,
        active_tasks: dict[str, ray.ObjectRef],
        exec_ctx: ExecutionContext,
    ) -> list[TaskMetadata] | None:
        """Run one maintenance cycle."""
        ...

    def resume(
        self,
        cache: TaskCache,
        lock: Any,
        run_id: str,
        from_step: str | None = None,
    ) -> bool:
        """Manually recovers/resumes a targeted task by run_id."""
        ...
