"""Alert hooks and payload builders for the quarantine subsystem."""

from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any

import polars as pl
from loguru import logger

LOG = logger
RULE_COLUMN_PREFIX = (
    "err_"  # Convention for business-rule flag columns. build_alert_payload reads by prefix.
)
ERR_PARSING_FAILED = "err_parsing_failed"
"""Structural null check flag. Reserved — business rules must not use this name."""
QUARANTINE_REASON_COLUMN = "quarantine_reason"

LOG = logger

AlertHandler = Callable[[dict[str, Any]], None]
"""One notification destination. Receives the payload dict."""


def dispatch_alerts(
    handlers: Sequence[AlertHandler] | None,
    payload: dict[str, Any],
) -> None:
    """Call every handler with the payload.

    A handler that raises is logged and skipped, so one failing
    destination (a Slack timeout, a PagerDuty 500) does not block the
    others. Empty or None handlers is a no-op.
    """
    for handler in handlers or ():
        try:
            handler(payload)
        except Exception:
            LOG.exception(f"Alert handler {handler!r} failed")


def build_alert_payload(source: str, df: pl.DataFrame) -> dict[str, Any]:
    """Summarize a quarantine frame by grouping reason prefixes.

    The prefix before the first `:` in `quarantine_reason` is the category
    (e.g. `CSV_PARSING_ERROR`, `RULE_VIOLATION`). Aggregating by prefix
    works whether the frame came from one source or several.
    """
    categories: list[str] = []
    if QUARANTINE_REASON_COLUMN in df.columns:
        categories = (
            df[QUARANTINE_REASON_COLUMN]
            .cast(pl.Utf8)
            .str.extract(r"^([^:]+)", 1)
            .drop_nulls()
            .unique()
            .sort()
            .to_list()
        )

    return {
        "resource": source,
        "count": df.height,
        "timestamp": datetime.now().isoformat(),
        "error_summary": ", ".join(categories) if categories else "Unknown",
    }


def log_alert(metadata: dict[str, Any]) -> None:
    """Reference handler. Emits a structured warning log entry."""
    LOG.warning(
        "Quarantine alert | resource={resource} | bad_rows={count} | causes={summary}",
        resource=metadata["resource"],
        count=metadata["count"],
        summary=metadata["error_summary"],
    )
