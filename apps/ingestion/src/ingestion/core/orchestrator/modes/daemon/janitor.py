"""Daemon-specific task recovery and expiration handling."""

from pathlib import Path
from typing import TYPE_CHECKING, Any

import msgspec
from loguru import logger

from ingestion.core.models.task import ExecutionStatus, TaskManifestFile
from ingestion.core.models.task.types import TaskIdentity
from ingestion.utils.constants import CONFIG_FILENAME, MANIFEST_FILENAME

if TYPE_CHECKING:
    from ingestion.core.orchestrator.common import Janitor
    from ingestion.core.orchestrator.contracts.state import TaskStateView


LOG = logger


class DaemonJanitor:
    """Daemon-level janitorial manager handling reactive evictions, recoveries, and sweeps.

    Responsibilities:
    - Purely manages filesystem & workspace assets for tasks (cleanups, quarantine, recovery).
    - Evict physical assets of expired runs (both triggered workspaces and untriggered configs).
    - Recover failed tasks subject to retry limits.
    """

    def __init__(self, janitor: "Janitor") -> None:
        self.janitor = janitor
        self.exec_ctx = janitor.exec_ctx

    def evict_expired_run(
        self,
        record: "TaskStateView",
        task_context: Any | None = None,
        dry_run: bool | None = None,
    ) -> bool:
        """Evict physical assets and workspace files of an expired run.

        Handles both:
        - Triggered runs (have workspace folders)
        - Untriggered runs (only pending configuration files)
        """
        run_id = getattr(record, "run_id", str(record))
        triggered = getattr(record, "is_triggered", True)
        reason = "TTL_EXPIRED" if triggered else "UNTRIGGERED_STALE"
        full_reason = f"{reason} | Scheduled: {getattr(record, 'scheduled_at', 'N/A')}"

        # if use_dry_run:
        #     LOG.info(f"[DRY RUN] Would evict expired run {run_id} ({full_reason})")
        #     return True

        LOG.debug(f"Evicting run assets for {run_id}: {full_reason}")

        if triggered:
            return self._evict_triggered_run(record, run_id, full_reason)
        return self._evict_untriggered_run(record, run_id)

    def _evict_triggered_run(self, record: "TaskStateView", run_id: str, reason: str) -> bool:
        """Evict a run that has been triggered (has workspace)."""
        folder = self.janitor.exec_ctx.workspace.active_path / run_id
        if not folder.exists():
            folders = [f for f in self.janitor.scan_task_folders() if f.name == run_id]
            folder = folders[0] if folders else folder

        if not folder.exists():
            LOG.warning(f"Eviction failed: task folder for run_id={run_id} not found")
            return False

        try:
            workspace = self.janitor._workspace_for(  # ← changed
                TaskIdentity(
                    job_id=record.job_id,
                    dataset_id=record.dataset_id,
                    partition_date=str(record.partition_date),
                    run_id=run_id,
                ),
                folder=folder,
            )

            LOG.warning(f"Daemon evicting run_id={run_id}: {reason}")
            TaskManifestFile.update(
                workspace=workspace,
                updates={"status": ExecutionStatus.EXPIRED, "remarks": reason},
            )

            self.janitor.cleanup_workspace(run_id=run_id)
            return True
        except Exception:
            LOG.exception(f"Failed daemon eviction for run_id={run_id}")
            return False

    def _evict_untriggered_run(self, record: "TaskStateView", run_id: str) -> bool:
        """Evict a run that was never triggered (clean up orphaned/pending config)."""
        job_id = record.job_id
        dataset_id = record.dataset_id
        partition_date = record.partition_date

        if not record.partition_date:
            raise ValueError(f"Task {run_id} has no partition date")

        identity = TaskIdentity(
            job_id=job_id,
            dataset_id=dataset_id,
            partition_date=str(partition_date),
            run_id=run_id,
        )

        pending_config = (
            self.exec_ctx.workspace.active_path / f"{identity.key}:{run_id}_{CONFIG_FILENAME}"
        )
        if pending_config.exists():
            try:
                pending_config.unlink()
                LOG.debug(f"Purged orphaned config file: {pending_config.name}")
                return True
            except Exception:
                LOG.exception(f"Failed to remove orphaned config: {pending_config}")
                return False
        return True

    def recover_failed_tasks(self, dry_run: bool | None = None) -> list[Path]:
        """Scans the FAILED directory and recovers tasks within retry limits."""
        # effective_dry_run = dry_run if dry_run is not None else self.is_dry_run
        recovered = []

        failed_folders = list(self.janitor.scan_task_folders([self.exec_ctx.workspace.failed_path]))
        if not failed_folders:
            return recovered

        LOG.info(f"Checking {len(failed_folders)} tasks in FAILED directory for recovery")

        for folder in failed_folders:
            try:
                # Check retry count vs max_retries limit
                manifest_path = folder / MANIFEST_FILENAME
                config_path = folder / CONFIG_FILENAME

                retry_count = 0
                max_retries = 3

                if manifest_path.exists():
                    try:
                        manifest_data = msgspec.json.decode(manifest_path.read_bytes())
                        retry_count = manifest_data.get("retry_count", 0)
                    except Exception:
                        LOG.warning(f"Failed to read retry_count from manifest: {manifest_path}")

                if config_path.exists():
                    try:
                        config_data = msgspec.json.decode(config_path.read_bytes())
                        options = config_data.get("options", {})
                        max_retries = options.get("max_retries", max_retries)
                    except Exception:
                        LOG.warning(f"Failed to read max_retries from config: {config_path}")

                if retry_count >= max_retries:
                    LOG.warning(
                        f"Skipping task at {folder}: retry limit reached ({retry_count}/{max_retries})"
                    )
                    continue

                # if effective_dry_run:
                #     LOG.info(f"[DRY RUN] Would recover failed task at {folder}")
                # else:
                if self.janitor.recover_task(folder):
                    recovered.append(folder)
            except Exception:
                LOG.exception(f"Failed to process recovery for {folder}")

        return recovered

    def run_expiry_sweep(self, dry_run: bool | None = None) -> None:
        """Execute a sweep across active tasks to purge expired or old workspaces."""
        # effective_dry_run = dry_run if dry_run is not None else self.is_dry_run

        # if effective_dry_run:
        #     LOG.info("[DRY RUN] Starting simulated expiry sweep...")
        #     original_state = getattr(self.janitor, "dry_run", False)
        #     self.janitor.dry_run = True
        #     try:
        #         self.janitor.cleanup_workspace(expired=True)
        #     finally:
        #         self.janitor.dry_run = original_state
        # else:
        LOG.info("Starting active expiry sweep...")
        self.janitor.cleanup_workspace(expired=True)
