from typing import TYPE_CHECKING

from loguru import logger
from utils.dates import current_timestamp

from ingestion.core.activities.contracts.activity import Activity, ActivityResult
from ingestion.core.activities.types import ActivityType
from ingestion.utils.constants import (
    CONFIG_FILENAME,
    MANIFEST_FILENAME,
    STRIP_TZ_FOR_DB,
)

from .types import StartPayload

if TYPE_CHECKING:
    from ingestion.core.activities.types import ActivityContext
    from ingestion.core.models.task import TaskManifest, TaskWorkspace
    from ingestion.services.health.system import SystemMonitor

LOG = logger


@Activity.register(key=ActivityType.START.value)
class StartActivity(Activity[None]):
    config_class = None
    requires_disk_space: bool = False

    def pre_flight(
        self,
        system: "SystemMonitor",
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        manifest: "TaskManifest",
    ) -> None:
        """Verifies the physical integrity of the task workspace."""
        task_folder = workspace.path

        # 1. Verify Task Folder
        if not task_folder.exists():
            raise FileNotFoundError(f"Isolated task directory missing: {task_folder}")

        # 2. Verify manifest.json (The state source of truth)
        if not (task_folder / MANIFEST_FILENAME).exists():
            raise FileNotFoundError(f"Manifest missing at {task_folder / MANIFEST_FILENAME}")

        # 3. Verify config.json (The runtime instructions)
        if not (task_folder / CONFIG_FILENAME).exists():
            raise FileNotFoundError(f"Runtime config missing at {task_folder / CONFIG_FILENAME}")

        LOG.debug("Physical task artifacts verified", run_id=ctx.run_id)

    def _execute(
        self,
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        manifest: "TaskManifest",
    ) -> ActivityResult:
        # persist job-start metadata using engine helper
        start_ts = current_timestamp(naive=STRIP_TZ_FOR_DB).isoformat(sep=" ")

        # 5. Finalize (using the generic helper we discussed)
        # Note: Pass the Struct directly if save_stage_outcome() handles to_builtins
        LOG.info(
            "Task initialized",
            activity_type=self.type,
            job_id=ctx.job_id,
            run_id=ctx.run_id,
        )
        return ActivityResult(
            payload=StartPayload(
                step_id="start",
                start_time=start_ts,
                # worker_id=task.worker_id,
            )
        )
