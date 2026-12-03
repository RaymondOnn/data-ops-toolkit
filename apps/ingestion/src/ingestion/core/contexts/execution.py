"""Execution context and runtime configuration."""

from collections.abc import Iterable
from enum import StrEnum
from pathlib import Path
from typing import Any

from loguru import logger
from msgspec import Struct, field

from ingestion.core.activities.quarantine import QuarantineContext
from ingestion.core.models.task.types import TaskIdentity
from ingestion.services.metastore.types import MetastoreTables, get_metastore_tables
from ingestion.utils.constants import APP_TIMEZONE_LC

LOG = logger


class ExecutionMode(StrEnum):
    NORMAL = "normal"
    TEST = "test"
    DRY_RUN = "dry_run"


class RayMode(StrEnum):
    LOCAL = "local"
    CLUSTER = "cluster"


class Env(StrEnum):
    LOCAL = "local"
    DEV = "dev"
    TEST = "test"
    PROD = "prod"


class ExecutionContext(Struct, kw_only=True, forbid_unknown_fields=True):
    """Global runtime configuration injected into all components."""

    workspace_dir: Path
    timezone: str = APP_TIMEZONE_LC
    execution_mode: ExecutionMode = ExecutionMode.NORMAL
    ray_mode: RayMode = RayMode.CLUSTER
    env: str = "local"
    always_on: bool = False
    code_pex_path: Path | None = None
    deps_pex_path: Path | None = None
    cache_config: dict[str, Any] = {}
    provider_config: dict[str, str] = {}
    task_queue_config: dict[str, str] = {}
    metadata_db_config: dict[str, Any] = {}
    quarantine_config: QuarantineContext = field(default_factory=QuarantineContext)
    disable_self_healing: bool = False
    stop_at_ts: float | None = None
    drain_timeout_secs: int = 600
    max_retries: int = 3

    # =========================================================================
    # Path Properties
    # =========================================================================

    @property
    def active_path(self) -> Path:
        return self.workspace_dir / "ACTIVE"

    # @property
    # def signal_path(self) -> Path:
    #     return self.workspace_dir / "signals"

    @property
    def health_path(self) -> Path:
        """Directory for per-service health snapshot files.

        Each tripped service writes a JSON snapshot here
        (.workspace/health/{name}.json). Files are observability artifacts
        only — the control plane reads from Diskcache, not these files.
        """
        return self.workspace_dir / "health"

    @property
    def state_path(self) -> Path:
        return self.workspace_dir / "state"

    @property
    def data_path(self) -> Path:
        return self.workspace_dir / "data"

    @property
    def failed_path(self) -> Path:
        return self.workspace_dir / "FAILED"

    @property
    def lock_file(self) -> Path:
        return self.workspace_dir / "orchestrator.lock"

    def get_managed_directories(self) -> Iterable[Path]:
        """Yield all core directories that must be writable."""
        yield from [
            self.workspace_dir,
            self.active_path,
            # self.signal_path,
            self.health_path,
            self.state_path,
            self.data_path,
            self.failed_path,
            self.workspace_dir / ".cache",
            self.workspace_dir / "logs",
        ]

    # =========================================================================
    # Mode Properties
    # =========================================================================

    @property
    def is_test(self) -> bool:
        return self.execution_mode == ExecutionMode.TEST

    @property
    def is_normal(self) -> bool:
        return self.execution_mode == ExecutionMode.NORMAL

    @property
    def is_dry_run(self) -> bool:
        return self.execution_mode == ExecutionMode.DRY_RUN

    @property
    def is_prod(self) -> bool:
        return self.env == Env.PROD

    # =========================================================================
    # Path Resolution
    # =========================================================================

    def get_run_path(self, identity: TaskIdentity, category: str = "ACTIVE") -> Path:
        """Get task run directory path."""
        return self.workspace_dir / category / identity.key / identity.run_id

    # def get_signal_name(self, identity: TaskIdentity, extension: str) -> str:
    #     """Generate signal filename for a task."""
    #     return f"{identity.key}:{identity.run_id}{extension}"

    def parse_task_id(self, full_string: str) -> TaskIdentity:
        """Parse colon-delimited string into TaskIdentity."""
        from ingestion.core.models.task.types import TaskIdentity

        return TaskIdentity.from_signal_stem(full_string)

    # =========================================================================
    # Serialization
    # =========================================================================

    def verify_serializable(self) -> bool:
        """Verify context can be pickled for Ray distribution."""
        import pickle

        try:
            for field in self.__struct_fields__:
                val = getattr(self, field)
                pickle.dumps(val)

            pickle.dumps(self)
            LOG.debug("ExecutionContext is serializable")
            return True
        except Exception as e:
            raise TypeError(f"ExecutionContext not picklable: {e}") from e

    def metastore(self) -> MetastoreTables:
        return get_metastore_tables(self.metadata_db_config)
