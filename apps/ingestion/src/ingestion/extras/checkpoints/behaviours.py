"""Per-``CheckpointType`` rules (Strategy + registry).

Each :class:`CursorBehavior` is stateless and pure: it takes values and returns
the new value, never touching the cursor. Lookback, backfill window, partition
enumeration, advancement and comparison for a type all live in its subclass.

To add a checkpoint type: add a ``CheckpointType`` member, then one subclass
decorated with ``@_register``. An import-time check fails if a type is missing.
"""

from datetime import datetime, timedelta
from typing import Any

import polars as pl
from utils.dates import parse_timestamp

from .types import CheckpointType

DATE_FMT = "%Y-%m-%d"


class CursorBehavior:
    """Rules for one ``CheckpointType``. Stateless and pure: methods take the
    values they need and return the new value; they never touch the cursor.

    Defaults describe a "plain" type: no backfill, no lookback, single-pass,
    cannot be advanced from a scalar, and the latest batch max wins.
    """

    ctype: CheckpointType
    supports_backfill: bool = False
    #: Persisted cursor is only meaningful for the ``update_key`` it was built on.
    key_bound: bool = False

    # ── window shaping ───────────────────────────────────────────────────
    def lookback(self, start: Any, days: int) -> Any:
        """Rewind ``start`` by ``days`` to catch late arrivals."""
        return start

    def backfill_window_start(self, partition_date: str, current: Any) -> Any:
        """Window start when entering ``partition_date`` during a backfill."""
        return current

    def target_partitions(self, window_start: Any, partition_date: str) -> list[str]:
        """Partitions to process this run. Single-pass unless overridden."""
        return [partition_date]

    # ── advancement ──────────────────────────────────────────────────────
    def scalar_window_end(self, value: Any) -> Any:
        """New ``window_end`` from a non-DataFrame input."""
        raise TypeError(f"Cannot advance {self.ctype.value} cursor with {type(value).__name__}")

    def from_batch(
        self,
        current: Any,
        df: pl.DataFrame,
        *,
        update_key: str | None,
        partition_key: str | None,
    ) -> Any:
        """New ``window_end`` after seeing ``df`` (only for BATCH_ADVANCES types)."""
        if df.is_empty() or not update_key or update_key not in df.columns:
            return current
        batch_max = df[update_key].max()
        if batch_max is None:
            return current
        return self.pick_max(current, batch_max)

    def pick_max(self, current: Any, batch_max: Any) -> Any:
        return batch_max if current is None else self._larger(current, batch_max)

    def _larger(self, current: Any, batch_max: Any) -> Any:
        return batch_max

    def _expect(self, value: Any, kind: type, what: str) -> Any:
        if not isinstance(value, kind):
            raise TypeError(f"{self.ctype.name} expects {what}, got {type(value).__name__}")
        return value


_BEHAVIORS: dict[CheckpointType, CursorBehavior] = {}


def _register(cls: type[CursorBehavior]) -> type[CursorBehavior]:
    if cls.ctype in _BEHAVIORS:
        raise RuntimeError(f"Duplicate behavior for {cls.ctype!r}")
    _BEHAVIORS[cls.ctype] = cls()
    return cls


def behavior_for(ctype: CheckpointType) -> CursorBehavior:
    return _BEHAVIORS[ctype]


def _to_epoch(v: Any) -> float:
    if isinstance(v, (int | float)):
        return float(v)
    return datetime.fromisoformat(str(v)).timestamp()


@_register
class MonotonicIdBehavior(CursorBehavior):
    ctype = CheckpointType.MONOTONIC_ID
    key_bound = True

    def _larger(self, current: Any, batch_max: Any) -> Any:
        return max(int(current), int(batch_max))


@_register
class MonotonicTimestampBehavior(CursorBehavior):
    ctype = CheckpointType.MONOTONIC_TIMESTAMP
    supports_backfill = True
    key_bound = True

    def lookback(self, start: Any, days: int) -> Any:
        return (datetime.fromisoformat(str(start)) - timedelta(days=days)).isoformat()

    def backfill_window_start(self, partition_date: str, current: Any) -> Any:
        return f"{partition_date}T00:00:00"

    def _larger(self, current: Any, batch_max: Any) -> Any:
        return current if _to_epoch(current) >= _to_epoch(batch_max) else batch_max


@_register
class PartitionDateBehavior(CursorBehavior):
    ctype = CheckpointType.PARTITION_DATE
    supports_backfill = True
    key_bound = True

    def lookback(self, start: Any, days: int) -> Any:
        dt = datetime.strptime(str(start), DATE_FMT) - timedelta(days=days)
        return dt.strftime(DATE_FMT)

    def backfill_window_start(self, partition_date: str, current: Any) -> Any:
        return partition_date

    def target_partitions(self, window_start: Any, partition_date: str) -> list[str]:
        """Enumerate the catch-up range (window_start, partition_date]."""
        if not window_start:
            return [partition_date]
        try:
            s = parse_timestamp(window_start, naive=True)
            e = parse_timestamp(partition_date, naive=True)
        except (ValueError, TypeError):
            return [partition_date]
        if s >= e:
            return [partition_date]
        days: list[str] = []
        cur = s + timedelta(days=1)
        while cur <= e:
            days.append(cur.strftime(DATE_FMT))
            cur += timedelta(days=1)
        return days

    def scalar_window_end(self, value: Any) -> Any:
        return self._expect(value, str, "a date string")


@_register
class LsnBehavior(CursorBehavior):
    ctype = CheckpointType.LSN
    key_bound = True

    def _larger(self, current: Any, batch_max: Any) -> Any:
        return max(str(current), str(batch_max))


@_register
class OffsetBehavior(CursorBehavior):
    ctype = CheckpointType.OFFSET

    def from_batch(
        self,
        current: Any,
        df: pl.DataFrame,
        *,
        update_key: str | None,
        partition_key: str | None,
    ) -> Any:
        """Per-partition max offsets: ``{partition_key: max_offset}``."""
        if df.is_empty():
            return current
        if not partition_key or not update_key:
            raise ValueError("OFFSET cursor requires partition_key and update_key")
        if partition_key not in df.columns or update_key not in df.columns:
            return current
        batch = df.group_by(partition_key).agg(
            pl.col(update_key).cast(pl.Int64).max().alias("_max")
        )
        merged = dict(current or {})
        for row in batch.iter_rows(named=True):
            p = str(row[partition_key])
            o = int(row["_max"])
            merged[p] = max(merged.get(p, o), o)
        return merged


@_register
class CursorTokenBehavior(CursorBehavior):
    ctype = CheckpointType.CURSOR

    def scalar_window_end(self, value: Any) -> Any:
        return self._expect(value, str, "a str")


@_register
class PageBehavior(CursorBehavior):
    ctype = CheckpointType.PAGE

    def scalar_window_end(self, value: Any) -> Any:
        return self._expect(value, dict, "a dict")


_missing = set(CheckpointType) - set(_BEHAVIORS)
if _missing:  # fail at import, not mid-run, when a new type lacks behavior
    raise RuntimeError(f"No CursorBehavior registered for: {sorted(_missing)}")
del _missing
