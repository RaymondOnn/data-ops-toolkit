"""Main orchestrator for task execution lifecycle."""

import sys
from pathlib import Path
from typing import Any

import msgspec
from loguru import logger
from utils.dates import current_timestamp

from ingestion.core.contexts import TaskContextBuilder
from ingestion.core.models.task import (
    ExecutionStatus,
    Task,
    TaskManifestFile,
    TaskSignal,
    TaskWorkspace,
)
from ingestion.core.models.task.types import TaskIdentity, TaskRef
from ingestion.services.connectors.factory import ServiceFactory
from ingestion.services.health import SystemMonitor
from ingestion.utils.constants import (
    CACHE_TASK_NAMESPACE,
    CONFIG_FILENAME,
)

from .janitor import Janitor
from .state import StateHub
from .task.manager import TaskManager

LOG = logger


def _enc_path(obj):
    if isinstance(obj, Path):
        return str(obj)
    raise TypeError(f"Cannot encode {type(obj).__name__}")


def log_app_context(exec_ctx, app_settings: dict) -> None:
    """Persist the effective ExecutionContext + resolved app.yaml for post-mortems."""
    payload = {
        "exec_ctx": msgspec.to_builtins(exec_ctx, enc_hook=_enc_path),
        "app_source": app_settings,
    }

    # Flat summary — one line, cheap, greppable in any sink
    LOG.info(
        "app_context.loaded",
        env=payload["exec_ctx"].get("env"),
        execution_mode=payload["exec_ctx"].get("execution_mode"),
        ray_mode=payload["exec_ctx"].get("ray_mode"),
        workspace_dir=payload["exec_ctx"].get("workspace_dir"),
        timezone=payload["exec_ctx"].get("timezone"),
        always_on=payload["exec_ctx"].get("always_on"),
    )

    # Full payload — nested under one key so it can't collide with loguru's
    # reserved fields (level/message/timestamp/name/...), and only serialized
    # when DEBUG is on
    LOG.debug("app_context.dump", app_context=payload)

    try:
        logs_dir = Path(exec_ctx.app.workspace_dir) / "logs"
        logs_dir.mkdir(parents=True, exist_ok=True)
        path = logs_dir / f"app_context.{exec_ctx.app.env}.json"
        path.write_bytes(msgspec.json.format(msgspec.json.encode(payload), indent=2))
    except Exception:
        LOG.exception("Could not write app_context.json")


class Orchestrator:
    """Main orchestrator managing task lifecycle, scheduling, and state."""

    def __init__(
        self,
        builder: TaskContextBuilder,
        state_hub: StateHub,
        task_manager: TaskManager,
        janitor: Janitor,
        scanner: Any = None,
    ):
        self.builder = builder
        self.exec_ctx = builder.build_execution_context()
        log_app_context(self.exec_ctx, builder.app_settings)

        self.state = state_hub
        self.tasks = task_manager
        self.janitor = janitor
        self.signals = scanner

        SystemMonitor(self.exec_ctx.app.workspace_dir)
        self._init_services()
        LOG.info("Orchestrator initialized")

    def _init_services(self) -> None:
        """Start service providers."""
        # Verify standard directories and vaults exist
        for dir_name in ["logs", "FAILED"]:
            (self.exec_ctx.app.workspace_dir / dir_name).mkdir(parents=True, exist_ok=True)

        try:
            ServiceFactory.get_provider(self.exec_ctx.app.secret_provider)
        except Exception:
            LOG.exception("Service initialization failed")
            raise

    def preflight_check(self) -> None:
        """Verify critical infrastructure before starting."""
        LOG.info("Running pre-flight checks...")
        try:
            _ = self.state.sink.metastore
        except Exception as e:
            LOG.critical(f"Database unreachable: {e}")
            self.state.close()  # Clean up only on failure
            raise

    def reconcile_tasks(self) -> None:
        """Reconcile completed steps: run janitor cleanup, quarantine, and state sync."""
        completed = self.tasks.process_completed_steps()
        for item in completed:
            match item.signal:
                case TaskSignal.DONE:
                    self._on_terminal_task(item.task, item.workspace, success=True)
                case TaskSignal.FAIL:
                    self._on_terminal_task(item.task, item.workspace, success=False)
                case TaskSignal.SYNC:
                    self._on_task_sync(item.task, item.workspace)
                case _:
                    pass

    def _on_terminal_task(self, task: Task, workspace: TaskWorkspace, success: bool) -> None:
        """Unified handler for terminal task states."""
        log_fn = LOG.success if success else LOG.error

        error_context = ""
        traceback_str = None
        manifest = None
        try:
            manifest = TaskManifestFile.load(workspace)
            if manifest and manifest.error:
                error_context = f" | Activity: {manifest.error.activity.upper()} | Error: {manifest.error.message}"
                traceback_str = manifest.error.traceback
        except FileNotFoundError:
            pass  # Workspace not yet created — legitimate race on fast paths
        except Exception:
            LOG.warning(
                "Could not load manifest for terminal task",
                run_id=task.run_id,
            )

        log_fn(f"Task {'completed' if success else 'failed'}: {task.run_id}{error_context}")
        if not success and traceback_str:
            LOG.error(f"Full traceback for {task.run_id}:\n{traceback_str}")

        self.state.sync_manifest(workspace.path, deep_sync=True)

        if success:
            self.janitor.cleanup_task(task)
        elif manifest and manifest.status != ExecutionStatus.BLOCKED:
            self.janitor.quarantine(workspace.path, "FAILED")

    def _on_task_sync(self, task: Task, workspace: TaskWorkspace) -> None:
        """Handle SYNC signals - both progress and blocked tasks."""
        metadata = None
        try:
            manifest = TaskManifestFile.load(workspace)
            if manifest and manifest.status == ExecutionStatus.BLOCKED:
                blocked_by = manifest.blocked_info.blocked_by if manifest.blocked_info else None
                if blocked_by:
                    metadata = {"blocked_by": blocked_by}
        except FileNotFoundError:
            pass
        except Exception:
            LOG.warning(
                "Could not load manifest for sync task",
                run_id=task.run_id,
            )

        self.state.sync_manifest(workspace.path, deep_sync=False, metadata=metadata)

    def submit_tasks(self) -> None:
        """Run one dispatch cycle: reconcile completed tasks, then dispatch new work."""
        self.reconcile_tasks()
        self.tasks.dispatch()

    def start_job(
        self,
        job_id: str,
        dataset_id: str | None = None,
        partition_date: str | None = None,
        overrides: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> set[str]:
        """Start a new job or task."""
        LOG.trace(
            "[DISPATCH] start job",
            job_id=job_id,
            dataset_id=dataset_id,
            partition_date=partition_date,
        )
        run_ids = set()
        contexts = self.builder.build(
            job_id=job_id,
            dataset_ids=dataset_id,
            partition_date=partition_date,
            overrides=overrides,
            run_id=run_id,
        )

        for ctx in contexts:
            task_ref = TaskRef(
                namespace=CACHE_TASK_NAMESPACE,
                status=ExecutionStatus.PROVISIONED,
                step_id=ctx.from_step,
                identity=TaskIdentity(
                    job_id=ctx.job_id,
                    dataset_id=ctx.dataset_id,
                    partition_date=ctx.partition_date,
                    run_id=ctx.run_id,
                ),
            )

            LOG.info(
                f"Provisioning task: {ctx.run_id}",
                job_id=ctx.job_id,
                dataset_id=ctx.dataset_id,
                partition_date=ctx.partition_date,
            )

            # Persist config
            config_path = (
                self.exec_ctx.workspace.active_path
                / f"{task_ref.id_key}:{ctx.run_id}_{CONFIG_FILENAME}"
            )
            config_path.write_bytes(msgspec.json.encode(ctx))

            # Register and provision
            self.state.update_task(
                run_id=ctx.run_id,
                updates={
                    "JOB_ID": ctx.job_id,
                    "DATASET_ID": ctx.dataset_id,
                    "PARTITION_DATE": ctx.partition_date,
                    "RUN_ID": ctx.run_id,
                    "CURRENT_STEP": ctx.from_step,
                    "JOB_STATUS": ExecutionStatus.PROVISIONED,
                    "LAST_UPDATED_AT_TS_LC": current_timestamp().isoformat(sep=" "),
                },
            )

            workspace = TaskWorkspace(
                job_id=ctx.job_id,
                dataset_id=ctx.dataset_id,
                partition_date=ctx.partition_date,
                run_id=ctx.run_id,
                exec_ctx=self.exec_ctx,
            )
            new_config_path = workspace.create(config_path)
            LOG.trace(
                "[DISPATCH] workspace created",
                run_id=ctx.run_id,
                path=str(workspace.path),
            )

            # Queue for execution
            queued_ref = self.tasks.enqueue(task_ref, config_file_path=new_config_path)
            if queued_ref:
                LOG.trace(
                    "[DISPATCH] task queued",
                    run_id=ctx.run_id,
                    status=queued_ref.status.value,
                )
                self.state.update_task(
                    ctx.run_id,
                    {
                        "JOB_ID": ctx.job_id,
                        "DATASET_ID": ctx.dataset_id,
                        "PARTITION_DATE": ctx.partition_date,
                        "RUN_ID": ctx.run_id,
                        "JOB_STATUS": queued_ref.status.value,
                        "CURRENT_STEP": queued_ref.step_id,
                        "LAST_UPDATED_AT_TS_LC": current_timestamp().isoformat(sep=" "),
                    },
                )

            run_ids.add(ctx.run_id)
            if self.signals and hasattr(self.signals, "notify"):
                self.signals.notify()

        return run_ids

    # FIXME: Update manifest looks weird
    def abort_job(self, task: Task, status: ExecutionStatus, reason: str | None = None) -> None:
        """Abort a running job."""
        LOG.error(f"Aborting job {task.job_id}: {status}", reason=reason)
        workspace = TaskWorkspace(
            job_id=task.job_id,
            dataset_id=task.dataset_id,
            partition_date=task.partition_date,
            run_id=task.run_id,
            exec_ctx=self.exec_ctx,
        )
        TaskManifestFile.update(
            workspace=workspace,
            updates={"status": status, "current_stage": ExecutionStatus.CANCELLED},
        )
        self.state.sync_manifest(workspace.path)

        if status == ExecutionStatus.EXPIRED:
            self.janitor.cleanup_task(task)

    def summarize_failures(self, run_ids: set[str]) -> None:
        """Print failure summary for failed runs."""
        print("\n" + "═" * 60)
        print(" PIPELINE POST-MORTEM ".center(60, "═"))
        print("═" * 60)

        failures = []

        for run_id in run_ids:
            record = self.state.store.records.get(run_id)
            if record and ExecutionStatus(record.JOB_STATUS) in (
                ExecutionStatus.FAILED,
                ExecutionStatus.BLOCKED,
            ):
                status = ExecutionStatus(record.JOB_STATUS).value
                error_info = record.ERRORS or {}
                error_type = error_info.get("error_type", "RuntimeError")
                message = error_info.get("message", "Unknown Error")
                step = error_info.get("step_id", record.CURRENT_STEP or "Unknown")
                failures.append(
                    f"[Run: {run_id} | Step: {step} | Status: {status}] {error_type}: {message}"
                )

        if failures:
            print("\n" + "═" * 60)
            print(" FAILURE SUMMARY ".center(60, "═"))
            print("═" * 60)
            for failure in failures:
                print(f"  ❌ {failure}")
            print("═" * 60)
            sys.exit(1)

        LOG.success("All tasks completed successfully.")
