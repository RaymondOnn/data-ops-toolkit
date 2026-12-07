"""Quarantine gate: parse, evaluate, split, notify."""

from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Literal

import polars as pl
from loguru import logger

from .alerts import (
    ERR_PARSING_FAILED,
    QUARANTINE_REASON_COLUMN,
    RULE_COLUMN_PREFIX,
    AlertHandler,
    build_alert_payload,
    dispatch_alerts,
    log_alert,
)
from .types import (
    LimitCheck,
    QuarantinePolicy,
    QuarantineResult,
    QuarantineThresholdExceeded,
)

LOG = logger
IS_QUARANTINED = "is_quarantined"
DEFAULT_REASON = "UPSTREAM_PARSE_ERROR"
# QUARANTINE_REASON_COLUMN = "quarantine_reason"
RESERVED_COLUMNS: frozenset[str] = frozenset(
    {
        ERR_PARSING_FAILED,
        IS_QUARANTINED,
        QUARANTINE_REASON_COLUMN,
    }
)
DEFAULT_ALERT_HANDLERS: tuple[AlertHandler, ...] = (log_alert,)


# =====================================================================
# Worker-safe functions — pure, no I/O, no state
# =====================================================================


RULE_VIOLATION = "RULE_VIOLATION"
PARSING_FAILURE = "PARSING_FAILURE"


def annotate(
    df: pl.DataFrame,
    predicate: pl.Expr,
    reason: str | pl.Expr,
    *,
    reason_column: str = QUARANTINE_REASON_COLUMN,
) -> pl.DataFrame:
    """Add a reason where predicate is true.

    - If reason_column is missing, create it (null where predicate is false).
    - If reason_column exists and a row already has a reason, append the
      new one with '; ' separator. This lets multiple annotate calls
      compose on the same row.
    """
    reason_expr = pl.lit(reason) if isinstance(reason, str) else reason

    if reason_column not in df.columns:
        return df.with_columns(
            pl.when(predicate)
            .then(reason_expr)
            .otherwise(pl.lit(None).cast(pl.String))
            .alias(reason_column)
        )

    return df.with_columns(
        pl.when(predicate & pl.col(reason_column).is_not_null())
        .then(pl.concat_str([pl.col(reason_column), reason_expr], separator="; "))
        .when(predicate)
        .then(reason_expr)
        .otherwise(pl.col(reason_column))
        .alias(reason_column)
    )


def quarantine_apply(
    df: pl.DataFrame,
    operation: Callable[
        [pl.DataFrame],
        tuple[pl.DataFrame, list[str]] | pl.DataFrame,
    ],
    *,
    identity_columns: list[str] | None = None,
    reason_column: str = QUARANTINE_REASON_COLUMN,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Run an operation, split on the reason column.

    Operation contract:
      - Takes a frame, returns the same frame with `reason_column` set.
      - Returns either the annotated frame, or (annotated_frame, relevant_cols)
        where relevant_cols is the list of columns the reasons mention.
      - May raise; if it does, every input row is quarantined with
        `OPERATION_FAILED: <type>: <msg>`.

    Returns (clean, quarantine). Both non-None. Either may be empty.
    When identity_columns or relevant_cols are non-empty, quarantine is
    trimmed to their union plus reason_column.
    """
    try:
        result = operation(df)
    except Exception as exc:
        reason = f"OPERATION_FAILED: {type(exc).__name__}: {exc}"
        LOG.exception(reason)
        quarantine = df.with_columns(pl.lit(reason).alias(reason_column))
        return pl.DataFrame(), quarantine

    if isinstance(result, tuple):
        annotated, relevant = result
    else:
        annotated, relevant = result, []

    if reason_column not in annotated.columns:
        return annotated, pl.DataFrame()

    mask = pl.col(reason_column).is_not_null()
    clean = annotated.filter(~mask).drop(reason_column)
    quarantine = annotated.filter(mask)

    if quarantine.is_empty():
        return clean, quarantine

    if identity_columns or relevant:
        keep = list(dict.fromkeys([*(identity_columns or []), *relevant, reason_column]))
        keep = [c for c in keep if c in quarantine.columns]
        quarantine = quarantine.select(keep)

    return clean, quarantine


def evaluate(
    df: pl.DataFrame,
    business_rules: dict[str, pl.Expr] | None = None,
) -> tuple[pl.DataFrame, list[str]]:
    """Annotate rows where a business rule fires.

    Returns (annotated, rule_dependency_columns).
    The caller is responsible for splitting via quarantine_apply.
    """
    rules = business_rules or {}
    _reject_rule_name_collisions(rules)
    if df.is_empty() or not rules:
        return df, []

    rule_deps: set[str] = set()
    for expr in rules.values():
        rule_deps.update(expr.meta.root_names())
    relevant = [c for c in rule_deps if c in df.columns]

    fired = pl.concat_str(
        [
            pl.when(expr)
            .then(pl.lit(name.removeprefix(RULE_COLUMN_PREFIX)))
            .otherwise(pl.lit(None))
            for name, expr in rules.items()
        ],
        separator=", ",
        ignore_nulls=True,
    )
    any_fired = pl.any_horizontal(list(rules.values()))

    return (
        annotate(df, any_fired, pl.concat_str([pl.lit("RULE_VIOLATION: "), fired])),
        relevant,
    )


def tag_rejects(
    df: pl.DataFrame,
    reason: str = "UPSTREAM_PARSE_ERROR",
    detail_column: str = "rejects_reason",
) -> pl.DataFrame:
    """Verify `quarantine_reason` is set, merged with a per-source detail.

    When the source provides a `detail_column` (DuckDB rejects put their
    explanation in `rejects_reason`), it is merged in as `<reason>: <detail>`.
    """
    if df.is_empty():
        return df
    if QUARANTINE_REASON_COLUMN in df.columns:
        return df

    if detail_column in df.columns:
        return df.with_columns(
            pl.concat_str(
                [
                    pl.lit(f"{reason}: "),
                    pl.col(detail_column).cast(pl.Utf8).fill_null("unknown"),
                ]
            ).alias(QUARANTINE_REASON_COLUMN)
        )

    return df.with_columns(pl.lit(reason).alias(QUARANTINE_REASON_COLUMN))


def combine(*frames: pl.DataFrame) -> pl.DataFrame:
    """Concatenate heterogeneous reject frames diagonally."""
    non_empty = [f for f in frames if f is not None and not f.is_empty()]
    if not non_empty:
        return pl.DataFrame()
    if len(non_empty) == 1:
        return non_empty[0]
    return pl.concat(non_empty, how="diagonal", rechunk=True)


def _reject_rule_name_collisions(rules: dict[str, pl.Expr]) -> None:
    collisions = RESERVED_COLUMNS & rules.keys()
    if collisions:
        raise ValueError(f"Business rule names collide with reserved columns: {collisions}")


def enrich(
    df: pl.DataFrame,
    default_reason: str = "VALIDATION_FAILURE",
    timestamp: str | None = None,
) -> pl.DataFrame:
    """Convert a raw quarantine frame to the fixed four-column schema.

    The output schema is stable across business-rule changes. New rules
    add keys to `raw_data`, never new columns. This is the shape the
    Parquet artifact and the metadata table both consume.

    Output columns, always in this order:

        __row_id              UInt32   Row index within this batch
        quarantine_reason     String   Reason, or default_reason
        quarantine_timestamp  String   ISO timestamp when enrich ran
        raw_data              String   JSON object of all other columns

    `raw_data` captures everything else, including the err_* flag columns
    produced by evaluate() and the quarantine_reason column when it was
    already present in the source frame.

    Args:
        df: A reject frame from evaluate(), tag_rejects(), or any source.
        default_reason: Value for `quarantine_reason` when the frame does
            not already carry one.
        timestamp: ISO timestamp string. Defaults to now.

    Returns:
        A four-column frame. Empty input returns an empty frame with the
        correct schema, so callers can always write it to Parquet.
    """
    if df.is_empty():
        return pl.DataFrame(
            schema={
                "__row_id": pl.UInt32,
                "quarantine_reason": pl.String,
                "quarantine_timestamp": pl.String,
                "raw_data": pl.String,
            }
        )

    ts = timestamp or datetime.now().isoformat()

    work = df.with_row_index("__row_id")

    if QUARANTINE_REASON_COLUMN not in work.columns:
        work = work.with_columns(pl.lit(default_reason).alias(QUARANTINE_REASON_COLUMN))

    work = work.with_columns(pl.lit(ts).alias("quarantine_timestamp"))

    data_cols = [
        c
        for c in work.columns
        if c not in ("__row_id", QUARANTINE_REASON_COLUMN, "quarantine_timestamp")
    ]

    if data_cols:
        work = work.with_columns(pl.struct(data_cols).struct.json_encode().alias("raw_data"))
    else:
        work = work.with_columns(pl.lit("{}").alias("raw_data"))

    return work.select(
        "__row_id",
        pl.col(QUARANTINE_REASON_COLUMN).alias("quarantine_reason"),
        "quarantine_timestamp",
        "raw_data",
    )


# =====================================================================
# Driver-side coordinator — stateful, single writer
# =====================================================================

LimitReason = Literal["hard_count", "consecutive", "rate"]


class QuarantineGate:
    """Run-scoped coordinator for quarantine on the driver.

    Holds config, hook, buffer, and destination. Call append() once per
    chunk that produces rejects, then finalize() once at the end. The
    buffer is JSONL on disk (append is O(rows), not O(file)) and survives
    a driver crash.
    """

    def __init__(
        self,
        context: QuarantinePolicy,
        alert_handlers: Sequence[AlertHandler] | None = None,
    ) -> None:
        self.context = context
        self.alert_handlers = list(
            alert_handlers if alert_handlers is not None else DEFAULT_ALERT_HANDLERS
        )
        # self._buffer = destination.with_suffix(".jsonl")

        self._reject_count = 0
        self._consecutive_reject_run = 0

        # Fail fast if the config's derived paths are not available.
        _ = context.destination
        _ = context.buffer
        if context.partition_key is None:
            raise ValueError("QuarantineContext.partition_key is required")

    @property
    def reject_count(self) -> int:
        return self._reject_count

    @property
    def consecutive_reject_run(self) -> int:
        return self._consecutive_reject_run

    def append(self, frame: pl.DataFrame) -> None:
        """Append one chunk's combined rejects to the buffer."""
        if frame.is_empty():
            self._consecutive_reject_run = 0
            return

        buffer = self.context.buffer
        buffer.parent.mkdir(parents=True, exist_ok=True)
        with buffer.open("a", encoding="utf-8") as f:
            frame.write_ndjson(f)

        self._reject_count += frame.height
        self._consecutive_reject_run += frame.height

    def check_limits(self, clean_rows_seen: int) -> LimitCheck:
        limit = self.context.hard_count_limit
        if limit is not None and self._reject_count >= limit:
            return LimitCheck(
                tripped=True,
                reason="hard_count",
                rejects_seen=self._reject_count,
                clean_seen=clean_rows_seen,
                value=float(self._reject_count),
                limit=float(limit),
            )

        consecutive = self.context.max_consecutive_rejects
        if consecutive is not None and self._consecutive_reject_run >= consecutive:
            return LimitCheck(
                tripped=True,
                reason="consecutive",
                rejects_seen=self._reject_count,
                clean_seen=clean_rows_seen,
                value=float(self._consecutive_reject_run),
                limit=float(consecutive),
            )

        target = self.context.target_error_rate
        if target is not None:
            seen = self._reject_count + clean_rows_seen
            if seen >= self.context.min_sample_size and (self._reject_count / seen) > target:
                return LimitCheck(
                    tripped=True,
                    reason="rate",
                    rejects_seen=self._reject_count,
                    clean_seen=clean_rows_seen,
                    value=self._reject_count / seen,
                    limit=target,
                )

        return LimitCheck(tripped=False)

    def trip_exception(self, check: LimitCheck) -> QuarantineThresholdExceeded:
        """Build the exception for a tripped check. Caller raises it."""
        return QuarantineThresholdExceeded(
            reason=check.reason or "unknown",
            value=check.value,
            limit=check.limit,
            rejects_seen=check.rejects_seen,
            clean_seen=check.clean_seen,
            partition_key=self.context.partition_key or "",
        )

    def finalize(self, clean_rows: int, timestamp: str | None = None) -> QuarantineResult | None:
        """Flush the partition buffer to a durable parquet.

        Steps:
        1. Read the JSONL buffer.
        2. Fire the per-partition alert (data quality signal).
        3. Enrich to the 4-column schema.
        4. Drop __row_id, add 5 context columns + source → 9 columns.
        5. Write destination parquet.
        6. Delete the buffer.

        Does NOT touch the database. The end-of-run `load_quarantine_to_metadata`
        reads the parquets written here and loads them in one batch.
        """
        buffer = self.context.buffer
        if not buffer.exists():
            return None

        aggregate = pl.read_ndjson(buffer)
        if aggregate.is_empty():
            buffer.unlink(missing_ok=True)
            return None

        self._dispatch_hook(aggregate)

        enriched = enrich(
            aggregate, default_reason=self.context.default_reason, timestamp=timestamp
        )
        enriched = enriched.drop("__row_id")
        enriched = enriched.with_columns(
            [pl.lit(v).alias(k) for k, v in self.context.context_columns.items()]
        )

        destination = self.context.destination
        destination.parent.mkdir(parents=True, exist_ok=True)
        enriched.write_parquet(destination)
        buffer.unlink(missing_ok=True)

        return self._build_result(quarantined_rows=aggregate.height, clean_rows=clean_rows)

    def _dispatch_hook(self, aggregate: pl.DataFrame) -> None:
        if not self.alert_handlers:
            return
        payload = build_alert_payload(str(self.context.destination), aggregate)
        dispatch_alerts(self.alert_handlers, payload)

    def _build_result(
        self,
        quarantined_rows: int,
        clean_rows: int,
    ) -> QuarantineResult:
        """Format a completed partition's counts into a result card.

        Only runs on the success path — a trip raises before finalize
        returns, so exceeded_threshold is always False here.
        """
        total_rows = clean_rows + quarantined_rows
        return QuarantineResult(
            total_rows=total_rows,
            clean_rows=clean_rows,
            quarantined_rows=quarantined_rows,
            error_pct=(quarantined_rows / total_rows) if total_rows else 0.0,
            exceeded_threshold=False,
        )
