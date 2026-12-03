from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING

import msgspec

from .extract.config import ExtractConfig
from .extract.types import ExtractPayload
from .publish.config import PublishConfig
from .publish.types import PublishPayload
from .start.types import StartPayload
from .transform.config import TransformConfig
from .transform.types import TransformPayload
from .write.config import WriteConfig
from .write.types import WritePayload

if TYPE_CHECKING:
    from ingestion.core.contexts.task import TaskContext

ActivityPayload = StartPayload | ExtractPayload | TransformPayload | WritePayload | PublishPayload


ActivityConfig = ExtractConfig | TransformConfig | WriteConfig | PublishConfig


class ActivityType(StrEnum):
    """Pipeline stages - enum order defines bitmask values."""

    START = "start"
    EXTRACT = "extract"
    TRANSFORM = "transform"
    WRITE = "write"
    # AUDIT = "audit"
    PUBLISH = "publish"

    # Execution order (can be different from enum order)

    # @cached_property
    # def bitmask(self) -> int:
    #     """Bitmask based on enum definition order (STABLE)."""
    #     return 1 << list(ActivityType).index(self)

    @property
    def token(self) -> str:
        """3-letter token."""
        return {
            self.START.value: "STA",
            self.EXTRACT.value: "EXT",
            self.TRANSFORM.value: "TFR",
            self.WRITE.value: "WRT",
            self.PUBLISH.value: "PUB",
        }.get(self.value, self.value[:3].upper())

    @classmethod
    def from_string(cls, value: str) -> "ActivityType":
        """Convert string to ActivityType enum member (case-insensitive)."""
        try:
            return cls(value.lower())
        except ValueError:
            valid = ", ".join([s.value for s in cls])
            raise ValueError(f"Invalid ActivityType '{value}'. Valid: {valid}") from None

    @classmethod
    def _ordered(cls) -> list["ActivityType"]:
        """Return stages in execution order."""
        order_map = {name: idx for idx, name in enumerate(STAGE_ORDER)}
        return sorted(cls, key=lambda s: order_map[s.value])

    @property
    def _index(self) -> int:
        """Position in execution order."""
        return self._ordered().index(self)

    def next(self) -> "ActivityType | None":
        """Next activity in execution order."""
        ordered = self._ordered()
        idx = self._index
        return ordered[idx + 1] if idx + 1 < len(ordered) else None

    def prev(self) -> "ActivityType | None":
        """Previous activity in execution order."""
        ordered = self._ordered()
        idx = self._index
        return ordered[idx - 1] if idx > 0 else None

    @classmethod
    def first(cls) -> "ActivityType":
        return cls._ordered()[0]

    @classmethod
    def last(cls) -> "ActivityType":
        return cls._ordered()[-1]


STAGE_ORDER = [
    ActivityType.START.value,
    ActivityType.EXTRACT.value,
    ActivityType.TRANSFORM.value,
    ActivityType.WRITE.value,
    ActivityType.PUBLISH.value,
]

ALL_STAGES = tuple(ActivityType)  # All stages in enum definition order


class ActivityContext(msgspec.Struct):
    job_id: str
    dataset_id: str
    run_id: str
    partition_date: str
    step_id: str
    next_step_id: str | None
    data_dir: Path
    workspace_dir: Path
    task_context: "TaskContext"
