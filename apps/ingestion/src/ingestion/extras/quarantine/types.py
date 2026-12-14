from pathlib import Path
from typing import Protocol, Self, runtime_checkable

import msgspec
from errors import InvalidData
from msgspec import Struct


class QuarantineResult(Struct, frozen=True):
    """Aggregated quarantine outcome for one extract run.

    Every field here is read by QuarantineOutcome downstream. Changing
    a field name is a breaking change for the pipeline.
    """

    total_rows: int
    clean_rows: int
    quarantined_rows: int
    error_pct: float
    exceeded_threshold: bool
    store_error: str | None = None

    @classmethod
    def combine(cls, results: list["QuarantineResult"]) -> "QuarantineResult | None":
        """Combine per-partition results into one run-level result.

        Returns None if the list is empty. Returns the single result
        unchanged if there is one. Otherwise sums the counts and derives
        error_pct from the totals.
        """
        if not results:
            return None
        if len(results) == 1:
            return results[0]
        clean = sum(r.clean_rows for r in results)
        quarantined = sum(r.quarantined_rows for r in results)
        total = clean + quarantined
        return cls(
            total_rows=total,
            clean_rows=clean,
            quarantined_rows=quarantined,
            error_pct=(quarantined / total) if total else 0.0,
            exceeded_threshold=False,
            store_error=next((r.store_error for r in results if r.store_error), None),
        )

    def with_store_error(self, error: str | None) -> Self:
        if error is None:
            return self
        return msgspec.structs.replace(self, store_error=error)


class QuarantineThresholdExceeded(InvalidData):
    """Raised when quarantine error counts or percentages exceed configured limits."""

    def __init__(
        self,
        *,
        reason: str,
        value: float,
        limit: float,
        rejects_seen: int,
        clean_seen: int,
        partition_key: str,
    ) -> None:
        self.reason = reason
        self.value = value
        self.limit = limit
        self.rejects_seen = rejects_seen
        self.clean_seen = clean_seen
        self.partition_key = partition_key
        super().__init__(
            f"Quarantine {reason} exceeded for partition {partition_key}: "
            f"{value} > {limit} ({rejects_seen} rejects, {clean_seen} clean)"
        )


@runtime_checkable
class QuarantinePolicy(Protocol):
    """What QuarantineGate needs from its config."""

    @property
    def destination(self) -> Path: ...
    @property
    def buffer(self) -> Path: ...
    @property
    def target_error_rate(self) -> float | None: ...
    @property
    def min_sample_size(self) -> int: ...
    @property
    def hard_count_limit(self) -> int | None: ...
    @property
    def max_consecutive_rejects(self) -> int | None: ...
    @property
    def default_reason(self) -> str: ...
    @property
    def partition_key(self) -> str | None: ...
    @property
    def context_columns(self) -> dict[str, str]: ...

    """Column name → value pairs added to the durable parquet for the
    metadata load. Must match the target table's column names."""


class LimitCheck(Struct, frozen=True):
    """Result of QuarantineGate.check_limits.

    When tripped is True, reason names which limit fired, and value/limit
    are the metric value and its configured threshold at the moment of
    the trip. When tripped is False, all other fields are zero values.
    """

    tripped: bool
    reason: str | None = None
    rejects_seen: int = 0
    clean_seen: int = 0
    value: float = 0.0
    limit: float = 0.0
