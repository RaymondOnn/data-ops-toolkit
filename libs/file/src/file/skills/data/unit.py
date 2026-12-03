import logging
from collections.abc import Callable
from dataclasses import dataclass

import polars as pl
from database.clients.duckdb import DuckDBClient

LOG = logging.getLogger(__name__)

# Formats that must be scanned one file per unit when quarantining.
# CSV: DuckDB disallows UNION_BY_NAME=True together with REJECTS_TABLE.
# Next sprint, JSON/XML (file-level quarantine) can be added here so a broken
# document cannot take down a multi-file scan.
ISOLATED_QUARANTINE_FORMATS = frozenset({"csv"})
SINGLE_ROOT_FORMATS = frozenset({"delta", "iceberg"})

# Column added to DuckDB rejects so rows can be traced back to their source.
QUARANTINE_FILE_COL = "file_path"


@dataclass(frozen=True)
class ReadUnit:
    """A single DuckDB scan unit (one or more files of the same format)."""

    files: list[str]
    ext: str
    rejects_table: str | None = None


def plan_read_units(
    resolved_files: list[str],
    ext_fn: Callable[[str], str],
    *,
    table_alias: str = "df",
    return_quarantine: bool = False,
) -> list[ReadUnit]:
    """Group resolved file paths into execution units, preserving input order.

    - Quarantined isolated formats (CSV) get 1 file per unit.
    - Single-root formats (`delta`, `iceberg`) get 1 root per unit.
    - Everything else is grouped by extension into one multi-file scan.

    Units are ordered by the first appearance of each file/group in the input,
    so `limit` semantics are predictable.
    """
    # key -> files. Singleton units use a unique key (ext, index);
    # grouped units share (ext, -1). Dict order == first-seen order.
    buckets: dict[tuple[str, int], list[str]] = {}

    for idx, path in enumerate(resolved_files):
        ext = (ext_fn(path) or "parquet").lower()
        isolated = ext in SINGLE_ROOT_FORMATS or (
            return_quarantine and ext in ISOLATED_QUARANTINE_FORMATS
        )
        buckets.setdefault((ext, idx if isolated else -1), []).append(path)

    units: list[ReadUnit] = []
    q_idx = 0
    for (ext, _), files in buckets.items():
        rejects_table = None
        if return_quarantine and ext in ISOLATED_QUARANTINE_FORMATS:
            rejects_table = f"rejects_{table_alias}_{q_idx}"
            q_idx += 1
        units.append(ReadUnit(files=files, ext=ext, rejects_table=rejects_table))
    return units


def drop_rejects(db: DuckDBClient, rejects_table: str | None) -> None:
    """Best-effort drop of a rejects table."""
    if not rejects_table:
        return
    # `<name>_scan` is the companion table set via `rejects_scan=` in
    # DuckDBClient.resolve_source_expr; IF EXISTS makes this safe without it.
    for table in (rejects_table, f"{rejects_table}_scan"):
        try:
            db.command(f"DROP TABLE IF EXISTS {table}")
        except Exception as e:
            LOG.debug("Could not drop rejects table %r: %s", table, e)


def fetch_csv_rejects(
    db: DuckDBClient,
    unit: ReadUnit,
    to_lazy_fn: Callable[[object], pl.LazyFrame],
) -> pl.LazyFrame:
    """Fetch a unit's rejects as a LazyFrame (tagged with file_path), then drop the table."""
    if not unit.rejects_table:
        return pl.LazyFrame()

    try:
        frame = to_lazy_fn(db.query(f"SELECT * FROM {unit.rejects_table}"))
        # Guard: with_columns on a column-less frame would fabricate a 1-row frame.
        if frame.collect_schema().len() > 0 and len(unit.files) == 1:
            frame = frame.with_columns(pl.lit(unit.files[0]).alias(QUARANTINE_FILE_COL))
    except Exception as e:
        LOG.debug("Rejects table %r not found or query failed: %s", unit.rejects_table, e)
        frame = pl.LazyFrame()
    finally:
        drop_rejects(db, unit.rejects_table)

    return frame


def concat_lazy_frames(frames: list[pl.LazyFrame]) -> pl.LazyFrame:
    """Combine LazyFrames using diagonal schema alignment.

    Frames with no columns (the "nothing here" sentinel) are skipped via a
    schema check. Zero-row frames that still carry a schema are kept so column
    information isn't lost. No data is collected.
    """
    usable = [f for f in frames if f.collect_schema().len() > 0]
    if not usable:
        return pl.LazyFrame()
    if len(usable) == 1:
        return usable[0]
    return pl.concat(usable, how="diagonal_relaxed")
