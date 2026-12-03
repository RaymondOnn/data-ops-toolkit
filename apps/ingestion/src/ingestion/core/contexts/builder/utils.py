"""Partition date helpers."""

from typing import Any

import pendulum
from utils.dates import current_timestamp

DEFAULT_TIMEZONE = "Asia/Singapore"
DEFAULT_FORMAT = "%Y-%m-%d"


def partition_datetime(
    spec: dict[str, Any] | None,
    override: str | None = None,
    timezone: str | None = None,
) -> pendulum.DateTime:
    """The partition's date: an ISO override ('YYYY-MM-DD'), else today plus the spec offset."""
    if override:
        try:
            return pendulum.from_format(override, "YYYY-MM-DD")
        except ValueError as e:
            raise ValueError(f"partition_date must be YYYY-MM-DD, got {override!r}") from e

    spec = spec or {}
    offset = spec.get("offset") or {}
    base = pendulum.instance(current_timestamp(timezone=timezone or DEFAULT_TIMEZONE, naive=True))
    return base.add(
        years=offset.get("years", 0),
        months=offset.get("months", 0),
        days=offset.get("days", spec.get("offset_days", 0)),
    )


def format_partition_date(dt: pendulum.DateTime, spec: dict[str, Any] | None) -> str:
    """Format per the spec's `format` / `wrap_quotes`. Applies to overrides too."""
    spec = spec or {}
    text = dt.strftime(spec.get("format", DEFAULT_FORMAT))
    return f"'{text}'" if spec.get("wrap_quotes") else text


def resolve_partition_date(
    spec: dict[str, Any] | None,
    override: str | None = None,
    timezone: str | None = None,
) -> str:
    """Formatted partition date (kept for callers that only need the string)."""
    return format_partition_date(partition_datetime(spec, override, timezone), spec)
