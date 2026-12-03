"""Immutable value objects and the run-state cursor.

No app-specific imports (shared ``utils`` only). No persistence. No WHERE-clause building.

Per-type rules (lookback, backfill window, partition enumeration, advancement,
comparison) live in :class:`CursorBehavior` subclasses, registered once per
``CheckpointType``. The cursor only orchestrates. To add a checkpoint type, add
one subclass; ``CheckpointCursor`` does not change.
"""
# from __future__ import annotations

import re
from typing import Any, Self

import polars as pl
from loguru import logger
from msgspec import Struct

from ingestion.extras.checkpoints.backfill import BackfillSpec

from .behaviours import behavior_for
from .types import BATCH_ADVANCES, CheckpointType, CheckpointTypeMismatch

LOG = logger

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")


# ─────────────────────────────────────────────────────────────────────────────
# Value object
# ─────────────────────────────────────────────────────────────────────────────
class Checkpoint(Struct, frozen=True):
    """Immutable resume state. ``value`` typing by ``type``::

        MONOTONIC_ID          int
        MONOTONIC_TIMESTAMP   ISO-8601 string
        PARTITION_DATE        "YYYY-MM-DD" string
        LSN                   string
        OFFSET                dict[str, int]   {partition_key: max_offset}
        CURSOR                string (opaque)
        PAGE                  dict (page / offset / limit)

    ``metadata`` is audit-only; never read to build a predicate.
    """

    job_id: str
    dataset_id: str
    type: CheckpointType
    value: Any = None
    metadata: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if not self.metadata:
            return
        for k in ("update_key", "partition_key"):
            if (v := self.metadata.get(k)) and not _IDENTIFIER_RE.match(str(v)):
                raise ValueError(f"Invalid {k}={v!r}: expected an identifier.")


# ─────────────────────────────────────────────────────────────────────────────
# Run cursor — pure state machine
# ─────────────────────────────────────────────────────────────────────────────
class CheckpointCursor(Struct):
    """In-flight run state. Advances ``window_end`` via :meth:`advance`.

    The cursor has no notion of WHERE clauses, dialects, or persistence —
    it only knows how to advance the value and enumerate target partitions.
    Type-specific rules are delegated to :func:`behavior_for`.
    """

    checkpoint: Checkpoint
    update_key: str | None
    partition_date: str
    window_start: Any  # fixed at begin() — the whole-run start
    window_end: Any  # current position
    backfill: BackfillSpec | None = None
    run_id: str = ""
    glob_template: str | None = None
    partition_key: str | None = None
    records_processed: int = 0

    @property
    def is_backfill(self) -> bool:
        return self.backfill is not None

    @classmethod
    def begin(
        cls,
        checkpoint: Checkpoint,
        *,
        partition_date: str,
        update_key: str | None,
        expected_type: CheckpointType | None = None,
        run_id: str = "",
        glob_template: str | None = None,
        partition_key: str | None = None,
        lookback_days: int = 0,
        force_reset: bool = False,
        backfill: BackfillSpec | None = None,
    ) -> Self:
        """Create a cursor for a fresh run.

        Raises ``CheckpointTypeMismatch`` if the persisted checkpoint type or
        update_key disagrees with the run configuration, unless
        ``force_reset=True`` (which starts from baseline).

        ``lookback_days`` rewinds the window start to catch late arrivals.
        Applies to PARTITION_DATE and MONOTONIC_TIMESTAMP only.
        """
        # Reject unsupported cursor types up front
        if backfill is not None and not behavior_for(checkpoint.type).supports_backfill:
            raise NotImplementedError(
                f"Backfill not supported for {checkpoint.type.value} — "
                f"partition-day backfill only applies to date/timestamp cursors."
            )

        expected_type = expected_type or checkpoint.type
        if force_reset and checkpoint.value is not None:
            LOG.warning(
                "force_reset=True: discarding persisted checkpoint {}/{} value={!r}.",
                job_id=checkpoint.job_id,
                dataset_id=checkpoint.dataset_id,
                checkpoint=checkpoint.value,
            )
            checkpoint = Checkpoint(
                job_id=checkpoint.job_id,
                dataset_id=checkpoint.dataset_id,
                type=expected_type,
                value=None,
                metadata=checkpoint.metadata,
            )

        if checkpoint.value is not None and not force_reset:
            if checkpoint.type is not expected_type:
                raise CheckpointTypeMismatch(
                    f"Persisted type {checkpoint.type!r} != configured "
                    f"{expected_type!r} for {checkpoint.job_id}/"
                    f"{checkpoint.dataset_id}. Pass force_reset=True to restart."
                )
            stored_key = (checkpoint.metadata or {}).get("update_key")
            if (
                update_key
                and stored_key
                and stored_key != update_key
                and behavior_for(checkpoint.type).key_bound
            ):
                raise CheckpointTypeMismatch(
                    f"Persisted update_key={stored_key!r} != configured {update_key!r}."
                )

        metadata = dict(checkpoint.metadata or {})
        metadata.update(update_key=update_key, partition_key=partition_key)
        checkpoint = Checkpoint(
            job_id=checkpoint.job_id,
            dataset_id=checkpoint.dataset_id,
            type=expected_type,
            value=checkpoint.value,
            metadata={k: v for k, v in metadata.items() if v is not None},
        )

        start = checkpoint.value
        if lookback_days and start is not None:
            start = behavior_for(checkpoint.type).lookback(start, lookback_days)

        return cls(
            checkpoint=checkpoint,
            update_key=update_key,
            partition_date=partition_date,
            window_start=start,
            window_end=start,
            run_id=run_id,
            glob_template=glob_template,
            partition_key=partition_key,
        )

    def enter_partition(self, partition_date: str) -> None:
        """Reset the window to the partition's start, backfill only.

        No-op for incremental — the cursor's persisted position carries across
        partitions and must not be reset.
        """
        if not self.is_backfill:
            return
        behavior = behavior_for(self.checkpoint.type)
        self.window_start = behavior.backfill_window_start(partition_date, self.window_start)
        self.window_end = self.window_start

    # ── partition enumeration ────────────────────────────────────────────
    def target_partitions(self) -> list[str]:
        """Partitions to process this run.

        An explicit backfill wins. Otherwise PARTITION_DATE enumerates the
        catch-up range and every other type is single-pass.
        """
        if self.backfill is not None:
            return list(self.backfill.partitions)
        return behavior_for(self.checkpoint.type).target_partitions(
            self.window_start, self.partition_date
        )

    # ── unified state advancement ────────────────────────────────────────
    def advance(self, value: Any) -> None:
        """Advance cursor state from the natural input for this type.

        - ``pl.DataFrame`` on batch types: counts records + advances from max.
        - ``pl.DataFrame`` on any type: counts records only.
        - ``str`` on PARTITION_DATE / CURSOR: sets ``window_end``.
        - ``dict`` on PAGE: sets ``window_end``.

        Raises:
            TypeError: value shape doesn't match the checkpoint type.
        """
        ctype = self.checkpoint.type
        behavior = behavior_for(ctype)

        if isinstance(value, pl.DataFrame):
            self.records_processed += value.height
            if ctype in BATCH_ADVANCES:
                self.window_end = behavior.from_batch(
                    self.window_end,
                    value,
                    update_key=self.update_key,
                    partition_key=self.partition_key,
                )
            return

        self.window_end = behavior.scalar_window_end(value)

    # ── handoff ──────────────────────────────────────────────────────────
    def finalize(self) -> Checkpoint:
        """Checkpoint to expose for the next run's load."""
        new_value = self.window_end if self.window_end is not None else self.checkpoint.value
        return Checkpoint(
            job_id=self.checkpoint.job_id,
            dataset_id=self.checkpoint.dataset_id,
            type=self.checkpoint.type,
            value=new_value,
            metadata={
                **(self.checkpoint.metadata or {}),
                "run_id": self.run_id,
                "records_processed": self.records_processed,
            },
        )

    def as_checkpoint(self) -> Checkpoint:
        """Snapshot the cursor's current position as a Checkpoint.

        Use for mid-run reads (e.g. ``api_query_params(cursor.as_checkpoint())``)
        or to test what the next commit would look like without finalizing.
        """
        return Checkpoint(
            job_id=self.checkpoint.job_id,
            dataset_id=self.checkpoint.dataset_id,
            type=self.checkpoint.type,
            value=self.window_end,
            metadata=self.checkpoint.metadata,
        )
