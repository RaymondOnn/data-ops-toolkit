"""Execution context and runtime configuration.

Three objects, split by reason to change:

* ``Workspace``        filesystem layout under the workspace root (pure paths).
* ``AppConfig``        static application settings; mirrors ``app.yaml`` key for key.
* ``ExecutionContext`` one run's policy (mode, retries, ray, ...) plus its ``AppConfig``.

``ExecutionContext`` keeps forwarding properties for the old flat API
(``ctx.cache_config``, ``ctx.active_path``, ``ctx.get_run_path(...)``, ...) so existing
call sites keep working. New code should depend on the narrowest object it needs, e.g. take
a ``Workspace`` instead of a whole context when only paths are used.
"""

from collections.abc import Iterable
from enum import StrEnum
from pathlib import Path
from typing import Any

from loguru import logger
from msgspec import Struct, field
from resilience.retry.policy import RetryPolicy

from ingestion.core.activities.quarantine import QuarantineContext
from ingestion.core.models.task.types import TaskIdentity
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


# =============================================================================
# Workspace: filesystem layout
# =============================================================================


class Workspace(Struct, frozen=True):
    """Directory layout under the workspace root. Pure paths, no configuration."""

    root: Path

    @property
    def active_path(self) -> Path:
        return self.root / "ACTIVE"

    @property
    def health_path(self) -> Path:
        """Directory for per-service health snapshot files.

        Each tripped service writes a JSON snapshot here
        (.workspace/health/{name}.json). Files are observability artifacts
        only — the control plane reads from Diskcache, not these files.
        """
        return self.root / "health"

    @property
    def state_path(self) -> Path:
        return self.root / "state"

    @property
    def data_path(self) -> Path:
        return self.root / "data"

    @property
    def failed_path(self) -> Path:
        return self.root / "FAILED"

    @property
    def lock_file(self) -> Path:
        return self.root / "orchestrator.lock"

    @property
    def cache_path(self) -> Path:
        return self.root / ".cache"

    @property
    def logs_path(self) -> Path:
        return self.root / "logs"

    def managed_directories(self) -> Iterable[Path]:
        """Yield all core directories that must be writable."""
        yield from [
            self.root,
            self.active_path,
            self.health_path,
            self.state_path,
            self.data_path,
            self.failed_path,
            self.cache_path,
            self.logs_path,
        ]

    def run_path(self, identity: TaskIdentity, category: str = "ACTIVE") -> Path:
        """Get task run directory path."""
        return self.root / category / identity.key / identity.run_id


# =============================================================================
# AppConfig: static application settings (app.yaml)
# =============================================================================


class AppConfig(Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Application settings. Field names match the ``app.yaml`` keys.

    Decoding is strict: an ``app.yaml`` key not defined here raises instead of
    being ignored.
    """

    workspace_dir: Path
    env: Env = Env.LOCAL
    timezone: str = APP_TIMEZONE_LC
    cache: dict[str, Any] = {}
    secret_provider: dict[str, str] = {}
    task_queue: dict[str, str] = {}
    meta_db: dict[str, Any] = {}
    quarantine: QuarantineContext = field(default_factory=QuarantineContext)
    # Retry policy for transient task failures. Code default matches the app.yaml default.
    retry: RetryPolicy = field(
        default_factory=lambda: RetryPolicy(max_retries=3, min_backoff=30, max_backoff=600)
    )

    @property
    def metadata_db_config(self) -> dict[str, Any]:
        """Connection settings for the metadata store (``meta_db.connection``)."""
        return self.meta_db.get("connection") or {}


# =============================================================================
# ExecutionContext: one run's policy + the app config
# =============================================================================


class ExecutionContext(Struct, kw_only=True, forbid_unknown_fields=True):
    """Runtime configuration injected into all components."""

    app: AppConfig
    execution_mode: ExecutionMode = ExecutionMode.NORMAL
    ray_mode: RayMode = RayMode.CLUSTER
    always_on: bool = False
    code_pex_path: Path | None = None
    deps_pex_path: Path | None = None
    disable_self_healing: bool = False
    stop_at_ts: float | None = None
    drain_timeout_secs: int = 600
    max_retries: int = 3

    # =========================================================================
    # Composition
    # =========================================================================

    @property
    def workspace(self) -> Workspace:
        return Workspace(root=self.app.workspace_dir)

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
        return self.app.env == Env.PROD

    # =========================================================================
    # Forwarding API (flat access used by existing call sites)
    # Prefer ctx.app.<x> / ctx.workspace.<x> in new code.
    # =========================================================================

    # @property
    # def env(self) -> Env:
    #     return self.app.env

    # @property
    # def timezone(self) -> str:
    #     return self.app.timezone

    # @property
    # def workspace_dir(self) -> Path:
    #     return self.app.workspace_dir

    # @property
    # def cache_config(self) -> dict[str, Any]:
    #     return self.app.cache

    # @property
    # def provider_config(self) -> dict[str, str]:
    #     return self.app.secret_provider

    # @property
    # def task_queue_config(self) -> dict[str, str]:
    #     return self.app.task_queue

    # @property
    # def metadata_db_config(self) -> dict[str, Any]:
    #     return self.app.metadata_db_config

    # @property
    # def quarantine_config(self) -> QuarantineContext:
    #     return self.app.quarantine

    # @property
    # def active_path(self) -> Path:
    #     return self.workspace.active_path

    # @property
    # def health_path(self) -> Path:
    #     return self.workspace.health_path

    # @property
    # def state_path(self) -> Path:
    #     return self.workspace.state_path

    # @property
    # def data_path(self) -> Path:
    #     return self.workspace.data_path

    # @property
    # def failed_path(self) -> Path:
    #     return self.workspace.failed_path

    # @property
    # def lock_file(self) -> Path:
    #     return self.workspace.lock_file

    # def get_managed_directories(self) -> Iterable[Path]:
    #     return self.workspace.managed_directories()

    def get_run_path(self, identity: TaskIdentity, category: str = "ACTIVE") -> Path:
        return self.workspace.run_path(identity, category)

    # def metastore(self) -> MetastoreTables:
    #     return self.app.metastore()

    @staticmethod
    def parse_task_id(full_string: str) -> TaskIdentity:
        """Parse colon-delimited string into TaskIdentity."""
        return TaskIdentity.from_signal_stem(full_string)

    # =========================================================================
    # Serialization
    # =========================================================================

    def verify_serializable(self) -> bool:
        """Verify context can be pickled for Ray distribution."""
        import pickle

        try:
            for name in self.__struct_fields__:
                pickle.dumps(getattr(self, name))

            pickle.dumps(self)
            LOG.debug("ExecutionContext is serializable")
            return True
        except Exception as e:
            raise TypeError(f"ExecutionContext not picklable: {e}") from e
