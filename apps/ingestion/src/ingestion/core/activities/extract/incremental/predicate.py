"""App-specific WHERE-clause builder for checkpoint cursors.

Dispatch is a registry keyed by ``(FilterScope, CheckpointType)``. Each entry is
a small pure function of :class:`WhereContext`. To support a new combination,
add one ``@_register(...)`` function — ``build_where_clause`` never changes.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from functools import wraps
from typing import Any

from ingestion.extras.checkpoints.checkpoint import Checkpoint, CheckpointType
from loguru import logger
from utils.dates import parse_timestamp

DATE_FMT = "%Y-%m-%d"
TS_FMT = "%Y-%m-%d %H:%M:%S"

FILES_META_TS_COL = "last_modified"
FILES_META_PATH_COL = "path"


class FilterScope(StrEnum):
    """Where a WHERE clause is applied. App-specific taxonomy."""

    SQL_TABLE = "sql_table"
    FILES_META = "files_meta"
    NONE = "none"


# ── dispatch ──────────────────────────────────────────────────────────────
@dataclass(frozen=True, slots=True)
class WhereContext:
    """Everything a strategy may need. Add fields here, not to every signature."""

    checkpoint: Checkpoint
    update_key: str | None = None
    partition_date: str | None = None
    glob_template: str | None = None

    @property
    def value(self) -> Any:
        return self.checkpoint.value


Builder = Callable[[WhereContext], str | None]
_BUILDERS: dict[tuple[FilterScope, CheckpointType], Builder] = {}


def _register(scope: FilterScope, *types: CheckpointType, needs_key: bool = False):
    """Register ``fn`` as the builder for ``scope`` x each of ``types``.

    ``needs_key``: the builder filters on ``update_key``. With no key there is
    nothing to filter on, so return ``None`` (no filter) — unless a persisted
    position exists, in which case that is a misconfiguration and we raise
    instead of silently re-reading everything.
    """

    def deco(fn: Builder) -> Builder:
        @wraps(fn)
        def guarded(ctx: WhereContext) -> str | None:
            if needs_key and not ctx.update_key:
                if ctx.value is not None:
                    raise ValueError(
                        f"{scope}/{ctx.checkpoint.type} has a persisted value "
                        f"({ctx.value!r}) but no update_key to filter on."
                    )
                return None
            return fn(ctx)

        for t in types:
            if (scope, t) in _BUILDERS:
                raise RuntimeError(f"Duplicate WHERE builder for {(scope, t)}")
            _BUILDERS[(scope, t)] = guarded
        return guarded

    return deco


def build_where_clause(
    checkpoint: Checkpoint,
    update_key: str | None,
    scope: FilterScope,
    *,
    partition_date: str | None = None,
    glob_template: str | None = None,
) -> str | None:
    """Return a WHERE clause for ``scope``, or ``None`` if inapplicable."""
    if scope is FilterScope.NONE:
        return None
    builder = _BUILDERS.get((scope, checkpoint.type))
    if builder is None:
        # A real scope with no builder means "no filter" => full rescan.
        # Surface it; it is almost always a config mismatch.
        logger.warning(
            "No WHERE builder for scope={} type={}; no filter applied.",
            scope.value,
            checkpoint.type.value,
        )
        return None
    return builder(WhereContext(checkpoint, update_key, partition_date, glob_template))


# ── SQL_TABLE strategies ──────────────────────────────────────────────────
@_register(FilterScope.SQL_TABLE, CheckpointType.MONOTONIC_ID, needs_key=True)
def _sql_monotonic_id(ctx: WhereContext) -> str | None:
    return None if ctx.value is None else f"{ctx.update_key} > {int(ctx.value)}"


@_register(FilterScope.SQL_TABLE, CheckpointType.LSN, needs_key=True)
def _sql_lsn(ctx: WhereContext) -> str | None:
    return None if ctx.value is None else f"{ctx.update_key} > {_q(ctx.value)}"


@_register(FilterScope.SQL_TABLE, CheckpointType.MONOTONIC_TIMESTAMP, needs_key=True)
def _sql_timestamp(ctx: WhereContext) -> str | None:
    # Window cursor: inclusive start, exclusive end at next-day midnight.
    return _and(
        None if ctx.value is None else f"{ctx.update_key} >= {_q(ctx.value)}",
        ctx.partition_date and f"{ctx.update_key} < {_q(_next_day_ts(ctx.partition_date))}",
    )


@_register(FilterScope.SQL_TABLE, CheckpointType.PARTITION_DATE, needs_key=True)
def _sql_partition_date(ctx: WhereContext) -> str | None:
    dates = _target_dates(ctx.checkpoint, ctx.partition_date)
    return f"{ctx.update_key} IN ({', '.join(map(_q, dates))})" if dates else None


# ── FILES_META strategies (fixed columns, so no update_key needed) ────────
@_register(FilterScope.FILES_META, CheckpointType.MONOTONIC_TIMESTAMP)
def _files_timestamp(ctx: WhereContext) -> str | None:
    # Position cursor: exclusive start, exclusive end.
    return _and(
        None if ctx.value is None else f"{FILES_META_TS_COL} > {_to_epoch(ctx.value)}",
        ctx.partition_date and f"{FILES_META_TS_COL} < {_day_end_epoch(ctx.partition_date)}",
    )


@_register(FilterScope.FILES_META, CheckpointType.PARTITION_DATE)
def _files_partition_date(ctx: WhereContext) -> str | None:
    dates = _target_dates(ctx.checkpoint, ctx.partition_date)
    if not dates:
        return None
    if ctx.glob_template:
        return _glob_clause(dates, ctx.glob_template)
    likes = (f"{FILES_META_PATH_COL} LIKE {_q(f'%{d}%')}" for d in dates)
    return "(" + " OR ".join(likes) + ")"


# ── API params (not a WHERE clause; kept here next to its sibling) ────────
def api_query_params(
    checkpoint: Checkpoint,
    *,
    cursor_param: str = "cursor",
) -> dict[str, Any]:
    """Query params for API sources (CURSOR / PAGE). Empty for other types."""
    if checkpoint.type is CheckpointType.CURSOR:
        return {cursor_param: checkpoint.value} if checkpoint.value else {}
    if checkpoint.type is CheckpointType.PAGE:
        return dict(checkpoint.value or {})
    return {}


# ── helpers ───────────────────────────────────────────────────────────────
def _and(*preds: str | None) -> str | None:
    return " AND ".join(p for p in preds if p) or None


def _target_dates(checkpoint: Checkpoint, partition_date: str | None) -> list[str]:
    if partition_date:
        return [partition_date]
    if checkpoint.type is CheckpointType.PARTITION_DATE and checkpoint.value:
        return [str(checkpoint.value)]
    return []


def _next_day_ts(date_str: str) -> str:
    """Return ``date_str + 1 day`` at midnight, formatted for SQL string comparison."""
    dt = parse_timestamp(date_str, naive=True) + timedelta(days=1)
    return dt.strftime(TS_FMT)


def _day_end_epoch(date_str: str) -> float:
    """Return the epoch seconds at ``date_str + 1 day`` (exclusive upper bound)."""
    return (parse_timestamp(date_str, naive=True) + timedelta(days=1)).timestamp()


def _to_epoch(v: Any) -> float:
    """Coerce a cursor value (epoch number, ISO string, datetime) to epoch seconds."""
    if isinstance(v, (int | float)):
        return float(v)
    return parse_timestamp(v, naive=True).timestamp()


def _q(s: Any) -> str:
    """SQL string literal with quote escaping."""
    return "'" + str(s).replace("'", "''") + "'"


def _date_tokens(d: str) -> dict[str, str]:
    dt = datetime.strptime(d, DATE_FMT)
    return {
        "partition_date": d,
        "year": dt.strftime("%Y"),
        "YYYY": dt.strftime("%Y"),
        "month": dt.strftime("%m"),
        "MM": dt.strftime("%m"),
        "day": dt.strftime("%d"),
        "DD": dt.strftime("%d"),
        "YYYYMMDD": dt.strftime("%Y%m%d"),
    }


def _glob_clause(dates: list[str], glob_template: str) -> str:
    tpl = glob_template.replace("{{", "{").replace("}}", "}")
    clauses = (
        f"{FILES_META_PATH_COL} LIKE {_q('%' + tpl.format(**_date_tokens(d)).replace('*', '%'))}"
        for d in dates
    )
    return "(" + " OR ".join(clauses) + ")"
