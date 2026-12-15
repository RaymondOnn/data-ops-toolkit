"""Task workspace management for local filesystem operations."""

import os
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

from ingestion.core.models.task.types import TaskIdentity, WorkspaceCategory
from ingestion.utils.constants import CONFIG_FILENAME, MANIFEST_FILENAME
from loguru import logger

if TYPE_CHECKING:
    from ingestion.core.contexts.execution import ExecutionContext

LOG = logger


class TaskWorkspace:
    """
    Local filesystem manager for task metadata and artifacts.

    This class handles the physical layout of a task's run directory,
    managing the manifest, configuration, and data vault symlinks. It ensures
    that file operations are atomic and paths are deterministic.

    Attributes:
        job_id (str): Unique identifier for the job.
        dataset_id (str): Unique identifier for the dataset.
        partition_date (str): The logical data partition date.
        run_id (str): Unique identifier for this specific execution.
        exec_ctx (ExecutionContext): Global execution context for path resolution.
        category (str): The top-level folder category (e.g., 'active', 'FAILED').
    """

    def __init__(
        self,
        *,
        job_id: str | None = None,
        dataset_id: str | None = None,
        partition_date: str | None = None,
        run_id: str | None = None,
        identity: TaskIdentity | None = None,
        exec_ctx: "ExecutionContext",
        category: WorkspaceCategory | str = WorkspaceCategory.ACTIVE,
    ) -> None:
        """Initializes the TaskWorkspace.

        Args:
            identity: TaskIdentity object (preferred).
            job_id: ID of the job (fallback if identity omitted).
            dataset_id: ID of the dataset (fallback).
            partition_date: Partition date (YYYY-MM-DD, fallback).
            run_id: Unique run ID (fallback).
            exec_ctx: Global execution context.
            category: Target root folder (defaults to 'active').
        """
        if identity is not None:
            self.identity = identity
        elif job_id and dataset_id and partition_date and run_id:
            self.identity = TaskIdentity(
                job_id=job_id,
                dataset_id=dataset_id,
                partition_date=partition_date,
                run_id=run_id,
            )
        else:
            raise ValueError(
                "TaskWorkspace requires either 'identity' or all four: "
                "job_id, dataset_id, partition_date, run_id."
            )
        self.exec_ctx = exec_ctx
        self.category = WorkspaceCategory.coerce(category)

    @property
    def job_id(self) -> str:
        return self.identity.job_id

    @property
    def dataset_id(self) -> str:
        return self.identity.dataset_id

    @property
    def partition_date(self) -> str:
        return self.identity.partition_date

    @property
    def run_id(self) -> str:
        return self.identity.run_id

    @property
    def _identity(self) -> TaskIdentity:
        """Returns the TaskIdentity object for the current workspace."""
        return self.identity

    @property
    def path(self) -> Path:
        """
        Constructs the full absolute path to the workspace directory.

        Returns:
            Path: The resolved directory path.
        """
        return self.exec_ctx.get_run_path(self._identity, category=self.category)

    @property
    def manifest_file(self) -> Path:
        """Returns the path to the manifest.json file."""
        return self.path / MANIFEST_FILENAME

    @property
    def config_file(self) -> Path:
        """Returns the path to the config.json file."""
        return self.path / CONFIG_FILENAME

    def get_data_path(self, step_id: str, partition_date: str | None = None) -> Path:
        """
        Constructs the data vault path for a specific pipeline activity and optional partition date.

        Args:
            step_id: The pipeline step identifier (e.g., 'extract').
            partition_date: Optional specific sub-partition date (e.g., '2026-08-31').

        Returns:
            Path: Activity data vault path or specific partition folder path.
        """
        base_path = (
            self.exec_ctx.workspace.data_path
            / self.job_id
            / self.dataset_id
            / self.partition_date
            / self.run_id
            / step_id
        )
        if partition_date:
            return base_path / f"partition_date={partition_date}"
        return base_path

    def get_partition_dir(self, step_id: str, partition_date: str) -> Path:
        """Helper to retrieve and verify a clean sub-partition directory."""
        p_dir = self.get_data_path(step_id, partition_date=partition_date)
        p_dir.mkdir(parents=True, exist_ok=True)
        return p_dir

    def exists(self) -> bool:
        """
        Verifies if the workspace directory exists on disk.

        Returns:
            bool: True if it exists and is a directory.
        """
        return self.path.is_dir()

    def create(self, config_source: str | Path) -> str:
        """
        Provisions the workspace directory and moves the config file into place.

        Args:
            config_source: The source path of the configuration file.
        """
        self.path.mkdir(parents=True, exist_ok=True)
        LOG.debug(f"Created workspace: {self.path}")

        src = Path(config_source)
        if src.exists() and not self.config_file.exists():
            shutil.move(str(src), str(self.config_file))
            LOG.debug(f"Moved config to: {self.config_file}")

        return str(self.config_file)

    @classmethod
    def category_for_path(cls, path: Path, exec_ctx: "ExecutionContext") -> WorkspaceCategory:
        """Determine which category folder contains this path.

        Raises ValueError if the path is not under any known category root.
        """
        roots = {
            WorkspaceCategory.ACTIVE: exec_ctx.workspace.active_path,
            WorkspaceCategory.FAILED: exec_ctx.workspace.failed_path,
        }
        for cat, root in roots.items():
            if path.is_relative_to(root):
                return cat
        raise ValueError(f"Path {path} is not under any known category folder")

    def relocate(self, new_category: WorkspaceCategory | str) -> bool:
        """Move workspace to a new category folder.

        Idempotent: returns False (no-op) if the workspace is already in
        ``new_category``. Raises ``FileNotFoundError`` if the source does
        not exist — the caller's ``category`` was wrong, or the workspace
        was already moved.

        Returns:
            True if the directory was moved, False if already in place.
        """
        new_cat = WorkspaceCategory.coerce(new_category)
        if new_cat == self.category:
            return False

        old_path = self.path
        if not old_path.exists():
            raise FileNotFoundError(
                f"Cannot relocate to {new_cat.value}: source does not exist at {old_path}"
            )

        new_path = self.exec_ctx.get_run_path(self.identity, category=new_cat)
        new_path.parent.mkdir(parents=True, exist_ok=True)
        LOG.info(f"Relocating workspace: {old_path} -> {new_path}")
        shutil.move(str(old_path), str(new_path))
        self.category = new_cat
        return True

    def delete(self, include_data: bool = True) -> None:
        """Delete workspace and optionally data artifacts."""
        # Delete metadata folder
        if self.path.is_dir():
            shutil.rmtree(self.path)

        # Delete orphaned config seed
        root_config = (
            self.exec_ctx.workspace.active_path
            / f"{self._identity.key}:{self.run_id}_{CONFIG_FILENAME}"
        )
        root_config.unlink(missing_ok=True)

        # Delete data vault
        if include_data:
            data_root = self.get_data_path("").parent
            if data_root.is_dir():
                LOG.debug(f"Purging data vault: {data_root}")
                shutil.rmtree(data_root)

                # Clean up empty parent directories
                for parent in data_root.parents:
                    if parent == self.exec_ctx.workspace.data_path:
                        break
                    try:
                        if not any(parent.iterdir()):
                            parent.rmdir()
                            LOG.trace(f"Removed empty parent: {parent}")
                        else:
                            break
                    except OSError:
                        break

    def create_marker(self, name: str) -> None:
        """Create a marker file in workspace."""
        (self.path / name).touch(exist_ok=True)

    def remove_marker(self, name: str) -> None:
        """Remove a marker file."""
        marker = self.path / name
        if marker.exists():
            if marker.is_dir() and not marker.is_symlink():
                shutil.rmtree(marker)
            else:
                marker.unlink()

    def write_text(self, filename: str, content: str) -> None:
        """Write text to a file in workspace."""
        (self.path / filename).write_text(content)

    def create_symlink(self, folder_name: str, data_path: Path) -> None:
        """Create symlink from workspace to activity data vault."""
        link = self.path / folder_name

        if link.exists() or link.is_symlink():
            link.unlink()

        rel_target = os.path.relpath(data_path, link.parent)
        link.symlink_to(rel_target, target_is_directory=True)
        LOG.debug(f"Created symlink: {link} -> {rel_target}")

    def reset_data_dir(self, step_id: str) -> Path:
        """Clear and prepare data vault for a activity."""
        path = self.get_data_path(step_id)
        if path.is_dir():
            LOG.debug(f"Emptying data folder: {step_id}")
            shutil.rmtree(path)
        path.mkdir(parents=True, exist_ok=True)
        return path
