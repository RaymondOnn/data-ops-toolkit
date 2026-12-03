"""Checkpoint taxonomy and exceptions — dependency-free."""

from enum import StrEnum


class CheckpointType(StrEnum):
    MONOTONIC_ID = "monotonic_id"
    MONOTONIC_TIMESTAMP = "monotonic_timestamp"
    PARTITION_DATE = "partition_date"
    LSN = "lsn"
    OFFSET = "offset"
    CURSOR = "cursor"
    PAGE = "page"


class CheckpointTypeMismatch(ValueError):
    """Persisted checkpoint type/cursor does not match the run configuration."""


BATCH_ADVANCES: frozenset[CheckpointType] = frozenset(
    {
        CheckpointType.MONOTONIC_ID,
        CheckpointType.MONOTONIC_TIMESTAMP,
        CheckpointType.LSN,
        CheckpointType.OFFSET,
    }
)
