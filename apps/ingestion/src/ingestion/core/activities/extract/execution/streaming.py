# ingestion/core/stages/extract/execution/streaming.py
"""Shared iteration helpers for producer-consumer and divide-and-conquer extractors.

These functions deal with the *shape of iteration* — enforcing limits while
streaming, draining queues with sentinel/error protocols — not with data
processing. Both `DataExtractor` (divide-and-conquer) and `APIExtractor`
(producer-consumer) consume them.
"""

import queue as _queue
from collections.abc import Iterator
from typing import Any

import polars as pl
from loguru import logger

LOG = logger


class QueueError:
    """Wrap an exception so it survives the queue round-trip.

    Ray serializes queue items. `BaseException` subclasses don't always
    round-trip cleanly. This envelope guarantees consumers/drivers see the
    exception on the other side and can re-raise it.
    """

    def __init__(self, exc: BaseException) -> None:
        self.exc = exc

    def __repr__(self) -> str:
        return f"QueueError({self.exc!r})"


def iter_queue_results(
    result_queue: Any,
    num_consumers: int,
    *,
    timeout_secs: float = 300.0,
) -> Iterator[Any]:
    """Drain a queue until all consumers signal completion.

    Protocol:
      - Consumers push results as opaque items.
      - Each consumer pushes `None` exactly once when it exits (in a
        `finally` block, so even on error).
      - A producer-side failure arrives as a `QueueError`; we re-raise its
        wrapped exception so the driver fails fast.

    Raises:
        RuntimeError: if no item arrives within `timeout_secs` (stalled pipeline).
        BaseException: re-raised from a forwarded `QueueError`.
    """
    consumers_done = 0
    while consumers_done < num_consumers:
        try:
            item = result_queue.get(timeout=timeout_secs)
        except _queue.Empty:
            raise RuntimeError(
                f"No consumer result in {timeout_secs:.0f}s "
                f"({consumers_done}/{num_consumers} consumers done); "
                "pipeline stalled"
            ) from None

        if item is None:
            consumers_done += 1
            continue
        if isinstance(item, QueueError):
            raise item.exc
        yield item


def enforce_limit_and_yield(
    results: Iterator[tuple[pl.DataFrame, pl.DataFrame]],
    global_limit: int | None,
) -> Iterator[tuple[pl.DataFrame, pl.DataFrame]]:
    """Yield `(clean, quarantine)` tuples, slicing the last clean chunk to hit `global_limit`.

    Quarantine rows are yielded in full — they don't count toward the limit
    (they're already-rejected data, useful for diagnostics even past the limit).

    `global_limit=None` → unlimited, but still filters empty results.
    """
    if global_limit is None:
        for clean_df, q_df in results:
            if not clean_df.is_empty() or not q_df.is_empty():
                yield clean_df, q_df
        return

    accumulated = 0
    for clean_df, q_df in results:
        out_df = clean_df

        if clean_df.height > 0:
            remaining = global_limit - accumulated
            if remaining <= 0:
                return
            if clean_df.height > remaining:
                out_df = clean_df.slice(0, remaining)
            accumulated += out_df.height

        if not clean_df.is_empty() or not q_df.is_empty():
            yield clean_df, q_df

        if accumulated >= global_limit:
            return
