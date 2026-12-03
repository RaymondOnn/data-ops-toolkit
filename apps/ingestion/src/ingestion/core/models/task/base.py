"""Task model representing a pipeline execution unit."""

from pathlib import Path
from typing import TYPE_CHECKING, Self

from ingestion.core.contexts.task import START_STEP_ID
from ingestion.core.models.task.types import TaskIdentity, TaskRef
from loguru import logger
from msgspec import Struct

from .manifest import TaskManifestFile

if TYPE_CHECKING:
    from ingestion.core.contexts.execution import ExecutionContext
    from ingestion.core.contexts.task import TaskContext

LOG = logger

# Constants
RECOVERY_WORKER = "recovery"
STOP_SIGNAL = "STOP"
RETRY_MARKER = ".retrying"
BLOCKED_MARKER = ".blocked"


class Task(Struct, frozen=True, gc=False):
    """Immutable execution task handle."""

    task_ref: "TaskRef"
    worker_id: str
    exec_ctx: "ExecutionContext"

    @property
    def job_id(self) -> str:
        return self.task_ref.identity.job_id

    @property
    def dataset_id(self) -> str:
        return self.task_ref.identity.dataset_id

    @property
    def run_id(self) -> str:
        return self.task_ref.identity.run_id

    @property
    def partition_date(self) -> str:
        return self.task_ref.identity.partition_date

    @property
    def target_step_id(self) -> str:
        return self.task_ref.step_id

    @property
    def id(self) -> str:
        return self.task_ref.id_key

    @property
    def context(self) -> "TaskContext":
        """Load task context from config file."""
        from ingestion.core.contexts.task import load_context

        workspace_path = self.exec_ctx.get_run_path(self.task_ref.identity)
        return load_context(workspace_path)

    @classmethod
    def from_path(
        cls,
        folder: Path,
        exec_ctx: "ExecutionContext",
        target_step_id: str | None = None,
        worker_id: str = RECOVERY_WORKER,
    ) -> Self:
        # load() always returns a TaskManifest or raises — never returns None
        manifest = TaskManifestFile.load(folder_path=folder)

        # run_id: prefer manifest (authoritative), fall back to folder name
        run_id: str = manifest.run_id or folder.name

        # partition_date lives in the parent folder name ("job_id:dataset_id:partition_date")
        parent_parts = folder.parent.name.split(":")
        partition_date: str = parent_parts[2] if len(parent_parts) > 2 else ""

        # Prefer manifest as the source of truth for full identity
        if manifest.job_id and manifest.dataset_id:
            identity = TaskIdentity(
                job_id=manifest.job_id,
                dataset_id=manifest.dataset_id,
                partition_date=partition_date,
                run_id=run_id,
            )
        else:
            # Legacy fallback: derive identity from "job_id:dataset_id:partition_date" folder name
            identity = TaskIdentity(
                job_id=parent_parts[0],
                dataset_id=parent_parts[1] if len(parent_parts) > 1 else "",
                partition_date=partition_date,
                run_id=run_id,
            )

        current_step = manifest.current_step_id or target_step_id or START_STEP_ID

        task_ref = TaskRef(
            namespace="task",
            status=manifest.status,
            step_id=current_step,
            identity=identity,
        )

        LOG.debug(f"Rehydrated task {run_id} at step {current_step}")
        return cls(task_ref=task_ref, worker_id=worker_id, exec_ctx=exec_ctx)
