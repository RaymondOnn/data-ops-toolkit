"""Task cleanup, quarantine, and recovery operations."""

import shutil
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import pendulum
from loguru import logger

from ingestion.core.contexts import ExecutionContext
from ingestion.core.contexts.task import load_context
from ingestion.core.models.task import (
    ExecutionStatus,
    Task,
    TaskManifestFile,
    TaskRef,
    TaskWorkspace,
)
from ingestion.core.models.task.types import TaskIdentity, WorkspaceCategory
from ingestion.utils.constants import MANIFEST_FILENAME
from ingestion.utils.decorators import log_dry_run

LOG = logger


class Janitor:
    """Handles task workspace cleanup, quarantine, and recovery."""

    def __init__(
        self,
        exec_ctx: ExecutionContext,
        active_tasks_fn: Callable[[], dict],
        enqueue_fn: Callable[[TaskRef, str], Any],
    ) -> None:
        self.exec_ctx = exec_ctx
        self._get_active_tasks = active_tasks_fn
        self._enqueue = enqueue_fn
        self.exec_ctx.workspace.failed_path.mkdir(parents=True, exist_ok=True)

    def _transition(
        self,
        workspace: TaskWorkspace,
        *,
        to_category: WorkspaceCategory,
        to_status: ExecutionStatus,
        **extra_updates: Any,
    ) -> None:
        """Move workspace directory and sync manifest status.

        Order: move first, then write status.
        - If the move fails, nothing changed and the caller can retry.
        - If the status write fails, the directory is correct but the manifest
        is stale; retrying this method is safe (the move is a no-op).
        """
        workspace.relocate(to_category)
        TaskManifestFile.update(
            workspace=workspace,
            updates={"status": to_status.value, **extra_updates},
        )

    def _workspace_for(
        self,
        identity: TaskIdentity,
        *,
        folder: Path | None = None,
    ) -> TaskWorkspace:
        """Construct a TaskWorkspace whose category matches its on-disk location."""
        category = (
            TaskWorkspace.category_for_path(folder, self.exec_ctx)
            if folder is not None
            else WorkspaceCategory.ACTIVE
        )
        return TaskWorkspace(
            identity=identity,
            exec_ctx=self.exec_ctx,
            category=category,
        )

    # ========== Public API ==========

    def cleanup_workspace(
        self,
        expired: bool = False,
        all_data: bool = False,
        run_id: str | None = None,
        older_than_days: int | None = None,
    ) -> None:
        """Clean workspace based on criteria."""
        if run_id:
            self._purge_run(run_id)
        elif all_data:
            self._wipe_workspace()
        else:
            self._purge_tasks(expired=expired, older_than_days=older_than_days)

    def quarantine(self, folder_path: Path, category: str) -> None:
        """Move a failed task workspace to quarantine."""
        try:
            task = Task.from_path(folder_path, self.exec_ctx)
            current_category = TaskWorkspace.category_for_path(folder_path, self.exec_ctx)
            workspace = TaskWorkspace(
                identity=task.task_ref.identity,
                exec_ctx=self.exec_ctx,
                category=current_category,
            )
            LOG.info(f"Re-locating {task.run_id} -> {category}")
            self._transition(
                workspace=workspace,
                to_category=WorkspaceCategory.coerce(category),
                to_status=ExecutionStatus.FAILED,
            )
        except Exception:
            LOG.exception(f"Quarantine failed for {folder_path}")

    def recover_task(self, folder_path: Path) -> bool:
        """Recover a quarantined / failed task workspace and re-queue it."""
        try:
            task = Task.from_path(folder_path, self.exec_ctx)
            workspace = TaskWorkspace(
                identity=task.task_ref.identity,
                exec_ctx=self.exec_ctx,
                category=TaskWorkspace.category_for_path(folder_path, self.exec_ctx),
            )
            manifest = TaskManifestFile.load(workspace=workspace)
            resume_step_id = manifest.current_step_id

            LOG.info(
                f"Recovering {task.run_id} from quarantine, resuming at step: {resume_step_id}"
            )

            self._transition(
                workspace,
                to_category=WorkspaceCategory.ACTIVE,
                to_status=ExecutionStatus.PENDING,
                current_step_id=resume_step_id,
                error=None,
                retry_count=0,
            )
            workspace.remove_marker(resume_step_id)

            updated_ref = TaskRef(
                identity=task.task_ref.identity,
                namespace=task.task_ref.namespace,
                status=ExecutionStatus.PENDING,
                step_id=resume_step_id,
            )

            self._enqueue(updated_ref, str(workspace.config_file))
            return True
        except Exception:
            LOG.exception(f"Recovery failed for {folder_path}")
            return False

    def cleanup_task(self, task: Task, *, folder: Path | None = None) -> None:
        """Apply cleanup policies to a completed task.

        Preserves workspace & data vaults if running in test/dry-run mode or if
        the run is marked as regression/baseline.
        """
        workspace = self._workspace_for(task.task_ref.identity, folder=folder)

        # Check for regression run markers or explicit retention overrides
        is_regression = (
            task.run_id.startswith("reg_")
            or task.context.overrides.get("regression_mode", False)
            or task.context.overrides.get("keep_data_vault", False)
        )

        preserve = any(
            [
                self.exec_ctx.is_test,
                self.exec_ctx.is_dry_run,
                is_regression,
            ]
        )

        if preserve:
            LOG.info(
                f"Preserving workspace and data vault for run_id={task.run_id} (Preservation mode active)"
            )
        else:
            LOG.debug(f"Purging workspace and data vaults for run_id={task.run_id}")
            workspace.delete(include_data=True)

    # ========== Purge Operations ==========

    def _purge_run(self, run_id: str) -> None:
        """Purge a specific run by ID."""
        count = sum(
            1
            for folder in self.scan_task_folders()
            if folder.name == run_id and self._purge_folder(folder, "Targeted cleanup")
        )
        if not count:
            LOG.warning(f"Run {run_id} not found")

    def _purge_roots(self, expired: bool, older_than_days: int | None) -> list[Path]:
        """Pick which roots to scan.

        - Expiry is an execution guard: only ACTIVE tasks can still be dispatched.
        - Age is a retention policy: applies to every category.
        """
        roots: list[Path] = []
        if expired:
            roots.append(self.exec_ctx.workspace.active_path)
        if older_than_days is not None:
            roots.extend(
                p
                for p in (
                    self.exec_ctx.workspace.active_path,
                    self.exec_ctx.workspace.failed_path,
                )
                if p not in roots
            )
        return roots

    def _expiry_reason(self, folder: Path, now: float) -> str | None:
        """Return a purge reason if the task is active and past its expiry."""
        if not folder.is_relative_to(self.exec_ctx.workspace.active_path):
            return None

        try:
            ctx = load_context(folder)
        except Exception:
            # Unreadable context shouldn't block the age-based check, but it
            # shouldn't vanish silently either.
            LOG.opt(exception=True).debug(f"Could not load context for expiry check: {folder}")
            return None

        if ctx.expires_at and ctx.expires_at < now:
            ts = pendulum.from_timestamp(ctx.expires_at)
            return f"Expired at {ts.to_datetime_string()}"
        return None

    @staticmethod
    def _age_reason(folder: Path, cutoff: float | None, older_than_days: int | None) -> str | None:
        """Return a purge reason if the folder is older than the retention cutoff."""
        if cutoff and folder.stat().st_mtime < cutoff:
            return f"Older than {older_than_days} days"
        return None

    def _purge_tasks(self, expired: bool = False, older_than_days: int | None = None) -> None:
        """Unified purge for expired or old tasks."""
        now = time.time()
        cutoff = now - (older_than_days * 86400) if older_than_days else None
        roots = self._purge_roots(expired, older_than_days)

        count = 0
        for folder in self.scan_task_folders(roots):
            reason = (self._expiry_reason(folder, now) if expired else None) or self._age_reason(
                folder, cutoff, older_than_days
            )

            if reason and self._purge_folder(folder, reason):
                count += 1

        if expired and not older_than_days:
            LOG.info(f"Purged {count} expired active tasks")
        elif older_than_days:
            LOG.info(f"Purged {count} tasks older than {older_than_days} days")

    def _purge_folder(self, folder: Path, reason: str | None = None) -> bool:
        """Purge a task folder."""
        if self.exec_ctx.is_dry_run:
            LOG.info(f"[DRY RUN] Would purge: {folder.name} ({reason})")
            return True

        active_ids = set(self._get_active_tasks().keys())
        if folder.name in active_ids:
            LOG.debug(f"Task still active. Skipping purge operation: {folder.name}")
            return False

        try:
            task = Task.from_path(folder, self.exec_ctx)
            workspace = self._workspace_for(task.task_ref.identity, folder=folder)
            LOG.warning(f"Purging {task.run_id}: {reason}")

            manifest = TaskManifestFile.load(workspace=workspace)
            if (
                manifest
                and (reason and "Expired" in reason)
                and manifest.status != ExecutionStatus.EXPIRED
            ):
                TaskManifestFile.update(
                    workspace=workspace,
                    updates={"status": ExecutionStatus.EXPIRED, "remarks": reason},
                )

            self.cleanup_task(task, folder=folder)
            return True
        except Exception:
            LOG.exception(f"Failed to purge {folder}")
            return False

    def scan_task_folders(self, roots: list[Path] | None = None) -> Iterable[Path]:
        """Scan for task folders containing manifests."""
        if roots is None:
            roots = [
                self.exec_ctx.workspace.active_path,
                self.exec_ctx.workspace.failed_path,
            ]

        for root in roots:
            if root.exists():
                for manifest in root.rglob(MANIFEST_FILENAME):
                    yield manifest.parent

    @log_dry_run
    def _wipe_workspace(self) -> None:
        """Delete entire workspace root directories."""
        paths = list(self.exec_ctx.workspace.managed_directories())
        if self.exec_ctx.workspace.lock_file.exists():
            paths.append(self.exec_ctx.workspace.lock_file)

        for path in paths:
            if not path.exists() or path == self.exec_ctx.app.workspace_dir:
                continue

            try:
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink()
                LOG.info(f"Deleted: {path}")
            except Exception:
                LOG.exception(f"Failed to delete {path}")

    # def audit_transitions(self) -> list[tuple[Path, WorkspaceCategory, ExecutionStatus]]:
    #     """Report workspaces whose directory and manifest disagree. Dry run only."""
    #     drift: list[tuple[Path, WorkspaceCategory, ExecutionStatus]] = []
    #     for folder in self.scan_task_folders():
    #         try:
    #             actual = TaskWorkspace.category_for_path(folder, self.exec_ctx)
    #             task = Task.from_path(folder, self.exec_ctx)
    #             workspace = TaskWorkspace(
    #                 identity=task.task_ref.identity,
    #                 exec_ctx=self.exec_ctx,
    #                 category=actual,
    #             )
    #             manifest = TaskManifestFile.load(workspace=workspace)
    #             expected = _expected_category_for(manifest.status)
    #             if expected != actual:
    #                 drift.append((folder, actual, manifest.status))
    #         except Exception:
    #             LOG.exception(f"Audit failed for {folder}")
    #     return drift


# TODO: Can we add a 'dry_run' flag to the Janitor class to allow simulating expiry sweeps without deleting files?
# TODO: How can we implement a 'dry_run' flag in the Janitor class that logs physical purges without deleting files?
# TODO: How can we implement a 'DRY_RUN' flag in the Janitor class so I can verify these eviction rules in the logs without actually deleting data?
