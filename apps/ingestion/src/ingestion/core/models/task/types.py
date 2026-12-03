from enum import StrEnum

import msgspec
from ingestion.core.models.task.status import ExecutionStatus
from ingestion.utils.constants import CACHE_TASK_NAMESPACE


class WorkspaceCategory(StrEnum):
    ACTIVE = "ACTIVE"
    FAILED = "FAILED"

    @classmethod
    def coerce(cls, value: "WorkspaceCategory | str") -> "WorkspaceCategory":
        if isinstance(value, cls):
            return value
        return cls(value.upper())


# ?: TaskSignalFile and TaskSignalType
class TaskSignal(StrEnum):
    SYNC = "sync"
    DONE = "done"
    FAIL = "fail"
    RETRY = "retry"
    EXPIRED = "expired"


# Centralized mapping of logical signals to physical file extensions
SUPPORTED_SIGNAL_EXTENSIONS = {f".{s.value}" for s in TaskSignal}


class TaskIdentity(msgspec.Struct, frozen=True):
    """Immutable physical identity of a task run."""

    job_id: str
    dataset_id: str
    partition_date: str
    run_id: str

    def __post_init__(self) -> None:
        for field, val in (
            ("job_id", self.job_id),
            ("dataset_id", self.dataset_id),
            ("partition_date", self.partition_date),
            ("run_id", self.run_id),
        ):
            if ":" in val:
                raise ValueError(f"TaskIdentity field {field} cannot contain colons: {val!r}")

    @classmethod
    def from_signal_stem(cls, stem: str) -> "TaskIdentity":
        """Parse signal filename stem into identity."""
        parts = stem.split(":")
        if len(parts) != 4:
            raise ValueError(f"Invalid signal stem: {stem}")
        return cls(*parts)

    @property
    def key(self) -> str:
        """Logical task key (JOB:DATASET:PARTITION)."""
        return f"{self.job_id}:{self.dataset_id}:{self.partition_date}"


class TaskRef(msgspec.Struct, frozen=True):
    """Routing handle combining identity with current execution state."""

    identity: TaskIdentity
    status: ExecutionStatus
    step_id: str
    namespace: str = CACHE_TASK_NAMESPACE

    def __post_init__(self) -> None:
        if ":" in self.step_id:
            raise ValueError(f"TaskRef step_id cannot contain colons: {self.step_id!r}")
        if ":" in self.namespace:
            raise ValueError(f"TaskRef namespace cannot contain colons: {self.namespace!r}")

    @classmethod
    def from_key(cls, key: str) -> "TaskRef":
        """Parse colon-delimited string into TaskRef."""
        parts = key.split(":")
        if len(parts) != 7:
            raise ValueError(f"Invalid TaskRef format: {key}")

        return cls(
            namespace=parts[0],
            status=ExecutionStatus(parts[1]),
            step_id=parts[2],
            identity=TaskIdentity(*parts[3:]),
        )

    @property
    def id_key(self) -> str:
        return self.identity.key

    @property
    def run_id(self) -> str:
        return self.identity.run_id

    def build(self, status: str | None = None, step_id: str | None = None) -> str:
        """Build cache key string with optional overrides."""
        return (
            f"{self.namespace}:"
            f"{status or self.status.value}:"
            f"{step_id or self.step_id}:"
            f"{self.identity.job_id}:{self.identity.dataset_id}:{self.identity.partition_date}:"
            f"{self.identity.run_id}"
        )

    def with_updates(
        self, status: ExecutionStatus | None = None, step_id: str | None = None
    ) -> "TaskRef":
        """Create new TaskRef with updated status/activity."""
        return msgspec.structs.replace(
            self,
            status=status if status is not None else self.status,
            step_id=step_id if step_id is not None else self.step_id,
        )
