"""App-side checkpoint wiring.

- Reads persisted state via ``Metastore``
- Resolves ``CheckpointType`` / ``FilterScope`` from config
- Bounds the manifest commit point and emits METRIC lines

Persistence happens downstream via the manifest — this module never writes
to the metadata DB.
"""

import time
from contextlib import contextmanager
from typing import Any

from ingestion.extras.checkpoints.backfill import BackfillSpec
from ingestion.extras.checkpoints.checkpoint import (
    Checkpoint,
    CheckpointCursor,
    CheckpointType,
)
from ingestion.extras.checkpoints.encoding import decode_metadata, decode_value
from ingestion.extras.checkpoints.metrics import CheckpointMetrics
from ingestion.services.metastore.checkpoint import CheckpointStoreReader
from loguru import logger

LOG = logger


# ── read path ────────────────────────────────────────────────────────────
def load_checkpoint(
    reader: CheckpointStoreReader | None,
    job_id: str,
    dataset_id: str,
    *,
    mode: str | Any = None,
    default_type: CheckpointType = CheckpointType.MONOTONIC_ID,
) -> Checkpoint:
    """Load the latest persisted checkpoint (or a fresh baseline).

    SNAPSHOT / FULL_REFRESH never resume — any persisted row is ignored so
    the run starts from a fresh baseline.
    """
    from ingestion.core.activities.models import WriteMode

    if not reader:
        return Checkpoint(job_id=job_id, dataset_id=dataset_id, type=default_type)

    m = str(mode).lower() if mode else ""
    if m in (WriteMode.SNAPSHOT.value, WriteMode.FULL_REFRESH.value):
        return Checkpoint(job_id=job_id, dataset_id=dataset_id, type=default_type)

    record = reader.get_latest_checkpoint(job_id=job_id, dataset_id=dataset_id)
    if not record:
        return Checkpoint(job_id=job_id, dataset_id=dataset_id, type=default_type)

    raw_type = getattr(record, "checkpoint_type", None) or default_type
    try:
        ctype = CheckpointType(raw_type)
    except ValueError:
        LOG.warning(
            "Unknown checkpoint_type {!r} for {}/{}; falling back to {!r}.",
            type_=raw_type,
            job_id=job_id,
            dataset_id=dataset_id,
            default=default_type,
        )
        ctype = default_type

    return Checkpoint(
        job_id=job_id,
        dataset_id=dataset_id,
        type=ctype,
        value=decode_value(getattr(record, "window_end", None), ctype),
        metadata=decode_metadata(getattr(record, "metadata", None)),
    )


# def target_partitions(cursor: CheckpointCursor) -> list[str]:
#     """Partitions to process this run. Thin alias for the cursor method."""
#     return cursor.target_partitions()


# ── manifest commit boundary ─────────────────────────────────────────────
@contextmanager
def checkpoint_scope(cursor: CheckpointCursor, *, partition_date: str = ""):
    """Bound a commit point and emit app-specific METRIC lines.

    On clean exit: advances ``PARTITION_DATE`` (if applicable) and logs SUCCESS.
    On error: logs FAILED, re-raises. Nothing is persisted from here — the
    caller embeds ``cursor.window_end`` into the manifest after the block.
    """
    start_value = cursor.window_end
    start_records = cursor.records_processed
    start_time = time.perf_counter()
    pipeline_id = f"{cursor.checkpoint.job_id}/{cursor.checkpoint.dataset_id}"

    try:
        yield cursor
    except Exception as e:
        _emit_metric(
            pipeline_id,
            cursor,
            start_time,
            start_records,
            start_value,
            success=False,
            error_type=type(e).__name__,
        )
        raise

    if (
        not cursor.is_backfill
        and cursor.checkpoint.type is CheckpointType.PARTITION_DATE
        and partition_date
    ):
        cursor.advance(partition_date)

    _emit_metric(
        pipeline_id,
        cursor,
        start_time,
        start_records,
        start_value,
        success=True,
    )


def _emit_metric(
    pipeline_id: str,
    cursor: CheckpointCursor,
    start_time: float,
    start_records: int,
    start_value: Any,
    *,
    success: bool,
    error_type: str | None = None,
) -> None:
    CheckpointMetrics(
        pipeline_id=pipeline_id,
        run_id=cursor.run_id,
        success=success,
        duration_seconds=time.perf_counter() - start_time,
        records_processed=cursor.records_processed - start_records,
        window_start=start_value,
        window_end=cursor.window_end,
        error_type=error_type,
        is_backfill=cursor.is_backfill,
    ).log()


def parse_backfill(spec: str | None) -> BackfillSpec | None:
    """Parse '2024-01-01:2024-01-15' (range) or '2024-01-01,05,10' (list)."""
    if not spec or not spec.strip():
        return None
    if ":" in spec:
        start, end = spec.split(":", 1)
        return BackfillSpec.from_range(start.strip(), end.strip())
    return BackfillSpec.from_list([d.strip() for d in spec.split(",") if d.strip()])
