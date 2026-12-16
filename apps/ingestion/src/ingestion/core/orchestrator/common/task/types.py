import functools
import time
from pathlib import Path
from traceback import format_exception
from typing import TYPE_CHECKING, Any, Self

import msgspec
from errors import Error

from ingestion.core.activities.types import ActivityType
from ingestion.core.contexts.task import START_STEP_ID
from ingestion.core.models.task.status import ExecutionStatus
from ingestion.core.models.task.types import TaskRef
from ingestion.core.orchestrator.common.task.timeout import TimeoutState
from ingestion.utils.constants import CACHE_TASK_NAMESPACE

if TYPE_CHECKING:
    from ingestion.core.models.task import Task, TaskSignal, TaskWorkspace


class TaskTransition(msgspec.Struct, frozen=True):
    """Represents the result of advancing a task through a completed step."""

    task: "Task"
    workspace: "TaskWorkspace"
    signal: "TaskSignal | None"


# =============================================================================
# TaskMetadata - Hot Cache Entry
# =============================================================================


@functools.lru_cache(maxsize=256)
def _load_cached_context(config_file: str):
    from ingestion.core.contexts.task import load_context

    return load_context(Path(config_file).parent)


class TaskMetadata(msgspec.Struct):
    """
    Runtime metadata for a task in the hot cache.

    Persisted on disk to survive orchestrator restarts.
    """

    job_id: str
    run_id: str
    dataset_id: str
    partition_date: str
    config_file: str
    current_step_id: str
    status: str = "WAITING"
    last_hb: float = msgspec.field(default_factory=time.time)
    next_attempt_ts: str | None = None
    retry_count: int = 0
    rollback_history: dict[str, str] = msgspec.field(default_factory=dict)
    rollback_stack: list[str] = msgspec.field(default_factory=list)
    expires_at: float | None = None
    blocked_by: str | None = None
    timeout_state: TimeoutState | None = None
    scheduled_at: float = msgspec.field(default_factory=time.time)
    mode: str | None = None

    @classmethod
    def from_ref(
        cls,
        ref: "TaskRef",
        config_file: str,
        expires_at: float | None = None,
        mode: str | None = None,
    ) -> "TaskMetadata":
        """Create metadata from a TaskRef."""
        if mode is None and config_file:
            try:
                ctx = _load_cached_context(config_file)
                mode = ctx.mode
            except Exception:
                mode = None

        return cls(
            job_id=ref.identity.job_id,
            run_id=ref.identity.run_id,
            dataset_id=ref.identity.dataset_id,
            partition_date=ref.identity.partition_date,
            status=ref.status.value,
            config_file=config_file,
            current_step_id=ref.step_id,
            last_hb=time.time(),
            expires_at=expires_at,
            mode=mode,
        )

    def to_ref(self) -> TaskRef:
        """Convert back to TaskRef."""
        from ingestion.core.models.task.types import TaskIdentity

        return TaskRef(
            namespace=CACHE_TASK_NAMESPACE,
            status=ExecutionStatus(self.status),
            step_id=self.current_step_id,
            identity=TaskIdentity(
                job_id=self.job_id,
                dataset_id=self.dataset_id,
                partition_date=self.partition_date,
                run_id=self.run_id,
            ),
        )

    def generate_cache_key(self, status_override: ExecutionStatus | None = None) -> str:
        """Centralizes key construction logic so it never leaks into business loops."""
        status_val = status_override.value if status_override else self.status
        return self.to_ref().build(status=status_val, step_id=self.current_step_id)

    @classmethod
    def from_raw_cache(cls, raw_data: Any) -> Self:
        """Safely decompresses or deserializes raw cache records."""
        if isinstance(raw_data, dict):
            return msgspec.convert(raw_data, type=cls)
        return msgspec.json.decode(raw_data, type=cls)

    def _get_task_context(self):
        return _load_cached_context(self.config_file)

    @property
    def current_step(self):
        ctx = self._get_task_context()
        return ctx.get_step(self.current_step_id)

    @property
    def current_stage(self) -> str:
        """Helper to resolve stage on-the-fly."""
        if self.current_step_id == START_STEP_ID:
            return ActivityType.START.value
        if context := self._get_task_context():
            return context.resolve_activity(self.current_step_id)
        # Fallback if context isn't loaded yet
        return ActivityType.START.value


class TaskResult(msgspec.Struct):
    """Payload returned by process_stage_task to the driver.

    Owns the worker/driver contract: how an exception becomes wire data
    (encode) and how the driver rebuilds a typed exception for outcome
    classification (decode). Keeping both here means the field names and
    the exception registry live next to the struct that depends on them.
    """

    run_id: str | None
    success: bool
    metadata: TaskMetadata | None
    error_type: str | None = None
    error_message: str | None = None
    error_payload: dict[str, Any] = msgspec.field(default_factory=dict)
    error_traceback: str | None = None
    error_disposition: str | None = None
    error_domain: str | None = None

    # -- Encoding (worker side) --------------------------------------------

    @classmethod
    def ok(cls, metadata: TaskMetadata | None) -> "TaskResult":
        """Build a success result."""
        return cls(
            run_id=metadata.run_id if metadata else None,
            success=True,
            metadata=metadata,
        )

    @classmethod
    def fail(cls, metadata: TaskMetadata | None, exc: Exception) -> "TaskResult":
        """Build a failure result by encoding the exception."""
        return cls(
            run_id=metadata.run_id if metadata else None,
            success=False,
            metadata=metadata,
            error_type=type(exc).__name__,
            error_message=str(exc),
            error_payload=cls._encode_payload(exc),
            error_traceback="".join(format_exception(type(exc), exc, exc.__traceback__)),
            error_disposition=exc.disposition.value if isinstance(exc, Error) else None,
            error_domain=exc.domain.value if isinstance(exc, Error) else None,
        )

    @staticmethod
    def _encode_payload(exc: Exception) -> dict[str, Any]:
        """Copy primitive attributes of an exception into a JSON-safe dict."""
        out: dict[str, Any] = {}
        for key, value in vars(exc).items():
            if isinstance(value, (str | int | float | bool | type(None))):
                out[key] = value
            elif isinstance(value, (list | dict)):
                try:
                    msgspec.json.encode(value)
                    out[key] = value
                except Exception:
                    out[key] = str(value)
            else:
                out[key] = str(value)

        # Properties that vars() cannot see
        for extra in ("result",):
            if (v := getattr(exc, extra, None)) is not None:
                out[extra] = (
                    str(v) if not isinstance(v, (str | int | float | bool | dict | list)) else v
                )

        return out
