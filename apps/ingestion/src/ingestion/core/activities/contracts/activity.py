"""Base classes for pipeline execution activities."""

import functools
import traceback
from abc import abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any, Generic, TypeVar, cast

import msgspec
from loguru import logger
from metaclasses.registry import ClassRegistry

from ingestion.core.activities.contracts.payload import BasePayload, ErrorInfo
from ingestion.core.activities.run_vars import RunVars
from ingestion.core.activities.types import ActivityType
from ingestion.core.models.task.manifest import (
    TaskManifest,
    TaskManifestFile,
    TaskManifestView,
)
from ingestion.core.models.task.status import ExecutionStatus
from ingestion.extras.hooks import HookRunner
from ingestion.services.health.system import SystemMonitor
from ingestion.utils.exceptions import OutOfDiskSpace, RollbackRequired

if TYPE_CHECKING:
    from ingestion.core.activities.types import ActivityConfig, ActivityContext
    from ingestion.core.contexts.step import StepContext
    from ingestion.core.models.task.workspace import TaskWorkspace

LOG = logger

T = TypeVar("T", bound="ActivityConfig | None")


class ActivityResult(msgspec.Struct, kw_only=True):
    """Standardized result returned by Activity._execute().

    Note: quarantine results must be attached to `payload.quarantine` directly
    by the activity, since BasePayload already defines that field.
    """

    payload: BasePayload | None = None
    data_folder: Path | None = None
    vars: dict[str, Any] = msgspec.field(default_factory=dict)


class Activity(
    ClassRegistry,
    Generic[T],
    registry_name="ActivityRegistry",
    auto_key=True,
    package_paths="ingestion.core.activities",
):
    """Base class for all pipeline activities."""

    requires_disk_space: bool = True
    config_class: type[T] | None = None

    def __init__(
        self,
        step: "StepContext",
    ):
        self.step = step
        self.step_id: str = step.id  # ID priority (fallback to activity name in StepContext)
        self.type: str = ActivityType(step.activity_type)
        self._config: T | None = None

    # @classmethod
    # def get_disk_free_stages(cls) -> list[type["Activity"]]:
    #     """Get all activity classes that don't require disk space."""
    #     activities = []
    #     for stage_key in set(cls.keys()):
    #         stage_cls = cls.get_class(stage_key)
    #         if issubclass(stage_cls, Activity) and not stage_cls.requires_disk_space:
    #             activities.append(stage_cls)
    #     return activities

    def _bind_config(self) -> None:
        """Bind activity config from task context."""
        if self.config_class is None:
            # Activity declares no config (e.g. StartActivity)
            self._config = None
            return

        cfg = self.step.config
        if cfg is None:
            raise RuntimeError(
                f"Step '{self.step_id}' (activity: '{self.type}') has no configuration bound."
            )
        if not isinstance(cfg, self.config_class):
            raise TypeError(
                f"Step '{self.step_id}' expected config of type {self.config_class.__name__}, "
                f"got {type(cfg).__name__}"
            )

        # Pyright can't connect the isinstance check on type[T] to T itself
        self._config = cast("T", cfg)

    @property
    def config(self) -> T:  # Returns T directly, guaranteed not None
        """Get activity config (validated)."""
        if self._config is None:
            raise RuntimeError(f"Activity '{self.type}' has no config (config_class is not set)")
        return self._config

    # def get_meta_repo(self, workspace: "TaskWorkspace") -> Any:
    #     """Retrieves or reuses the process-cached Metastore for the task."""
    #     if self._meta_repo is not None:
    #         return self._meta_repo
    #     from ingestion.services.metastore.base import Metastore

    #     # ServiceFactory hashes metadata_config and reuses the worker-level instance
    #     return Metastore(**workspace.exec_ctx.metadata_db_config)

    @staticmethod
    def _check_disk_space(step_id: str, system: SystemMonitor) -> None:
        """Verify sufficient disk space before execution."""
        # system: Any = self._health_checker or SystemMonitor(task.exec_ctx.workspace_dir)

        if system.is_disk_blocked():
            health = system.report
            if not health:
                raise ValueError("No system health report found!")
            raise OutOfDiskSpace(
                message=f"Disk at {health.disk_usage_pct:.1f}% - aborting step {step_id}",
                disk_usage=health.disk_usage_pct,
            )

    def _hook_scope(self, ctx, manifest, step_id):
        """Everything hooks may read except `vars` / `hooks` (those come from run_vars).

        Built here so that extras/hooks never imports core.
        """
        return {
            "partition_date": ctx.partition_date,
            "run_id": ctx.run_id,
            "job_id": ctx.job_id,
            "dataset_id": ctx.dataset_id,
            "workspace_dir": ctx.workspace_dir,
            "manifest": msgspec.to_builtins(manifest),
            "context": msgspec.to_builtins(ctx.task_context),
            **TaskManifestView(manifest).template_scope(step_id),
        }

    def pre_flight(
        self,
        system: SystemMonitor,
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        manifest: "TaskManifest",
    ) -> None:
        """
        Pre-execution checks and configuration binding.

        Decision: Config Binding.
        Since TaskContext now supports optional activity blocks, we must assert
        that the specific block required for this activity exists before starting
        execution. Binding it to self.stage_config simplifies subclass logic.
        """
        if self.requires_disk_space:
            self._check_disk_space(self.step_id, system=system)
        self._bind_config()

        # Inputs may read {{ vars.<key> }}. This step's own hook results do not exist yet.
        self.vars = RunVars.for_workspace(workspace)

    def render_placeholders(self, target: Any, manifest: "TaskManifest", step_id: str) -> Any:
        """Evaluate {{ ... }} in `target` against `steps.<id>` payloads and `upstream`."""
        from utils.template import render_runtime

        scope = {
            **TaskManifestView(manifest).template_scope(step_id or self.step_id),
            **self.vars.scope(),
        }
        return render_runtime(target, scope)

    # =========================================================================
    # Execution Methods
    # =========================================================================

    def execute(self, ctx, workspace, manifest) -> None:
        """Execute activity logic, persist outcomes, and handle terminal failures."""
        # Run variables live in the task workspace. Forget this step's hook results from an
        # earlier attempt (retry / rollback) so nothing stale is visible to its templates.
        self.vars = RunVars.for_workspace(workspace)
        self.vars.drop_hooks([self.step_id])

        # The lambda reads `manifest` when a hook phase starts, so rebinding `manifest`
        # below (after the payload is saved) is what the post-hooks see.
        runner = HookRunner(
            run_vars=self.vars,
            base_scope=lambda step_id: self._hook_scope(ctx, manifest, step_id),
        )
        runner.run_hooks(step_id=self.step_id, phase="pre", hooks=self.step.hooks)

        try:
            output: ActivityResult = self._execute(ctx=ctx, workspace=workspace, manifest=manifest)

        except Exception as error:
            # 1. TERMINAL FAILURE PATH: record the exception and mark the manifest FAILED.
            #    `output` does not exist here, so nothing below may use it.
            err_payload = ErrorInfo(
                step_id=self.step_id,
                activity_type=self.step.activity_type,
                error_type=type(error).__name__,
                message=str(error),
                traceback=traceback.format_exc(),
            )
            TaskManifestFile.update(
                workspace=workspace,
                updates={
                    "error": msgspec.to_builtins(err_payload),
                    "status": ExecutionStatus.FAILED.value,
                },
            )
            LOG.error(f"Activity '{self.type}' (step: {self.step_id}) failed: {error}")
            raise

        else:
            # 2. SUCCESS PATH. `output` only exists here. Order: run vars first, manifest second.
            if output.vars:
                self.vars.update_vars(output.vars)

            if output.data_folder:
                workspace.create_symlink(self.step_id, output.data_folder)

            if output.payload:
                updated_payloads = [*manifest.payloads, output.payload]
                TaskManifestFile.update(
                    workspace=workspace,
                    updates={"payloads": updated_payloads},
                )
                # Validation gate. Keep the reloaded manifest: it now contains this step's
                # payload, which `steps.<id>` / `upstream` in the post-hooks need.
                manifest = TaskManifestFile.load(workspace)

            runner.run_hooks(step_id=self.step_id, phase="post", hooks=self.step.hooks)

    @abstractmethod
    def _execute(
        self,
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        manifest: "TaskManifest",
    ) -> ActivityResult:
        """Execute activity logic. Returns next activity name or ActivityResult."""

    def validate_row_count(
        self, manifest: "TaskManifest", row_count: int, dep_step_id: str | None = None
    ) -> bool:
        """Validate activity row count.

        If row_count == 0 on the first attempt, raises RollbackRequired to force a re-attempt.
        If row_count == 0 persists after a re-attempt, sets task.manifest.is_empty_result_set = True
        and returns True.

        Returns:
            bool: True if empty result set confirmed, False if rows exist.
        """
        if row_count > 0:
            return False

        target_step = dep_step_id or self.step_id
        rollback_count = manifest.rollback_stack.count(target_step)

        if rollback_count == 0:
            LOG.warning(
                f"0 rows detected on first attempt for step '{target_step}'. Triggering re-attempt."
            )
            raise RollbackRequired(
                target_step,
                "Zero rows detected on first attempt; triggering re-attempt",
            )

        LOG.info(
            f"0 rows confirmed on re-attempt for step '{target_step}'. Flagging TaskManifest.is_empty_result_set=True."
        )
        manifest.is_empty_result_set = True
        return True


@functools.cache
def disk_free_activities() -> frozenset[str]:
    return frozenset(
        str(key).lower()
        for key in Activity.iter_keys()
        if not Activity.get_class(key).requires_disk_space
    )


DISK_FREE_ACTIVITIES = {
    str(key).lower()
    for key in Activity.iter_keys()
    if not Activity.get_class(key).requires_disk_space
}
