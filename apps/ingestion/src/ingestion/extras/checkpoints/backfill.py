# shared_utils/checkpoints/types.py
from datetime import datetime, timedelta

from msgspec import Struct


class BackfillSpec(Struct, frozen=True):
    """Explicit list of partition dates to re-process.

    ``from_range`` is a daily-partition convenience — formats are app-defined.
    """

    partitions: tuple[str, ...]

    @classmethod
    def from_range(cls, start: str, end: str) -> "BackfillSpec":
        s = datetime.strptime(start, "%Y-%m-%d")
        e = datetime.strptime(end, "%Y-%m-%d")
        if s > e:
            raise ValueError(f"Backfill start {start} > end {end}")
        out: list[str] = []
        cur = s
        while cur <= e:
            out.append(cur.strftime("%Y-%m-%d"))
            cur += timedelta(days=1)
        return cls(partitions=tuple(out))

    @classmethod
    def from_list(cls, dates: list[str]) -> "BackfillSpec":
        return cls(partitions=tuple(dict.fromkeys(dates)))  # dedupe, keep order
