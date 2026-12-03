"""Run metrics: one structured METRIC log line per checkpoint transaction."""

from typing import Any

from loguru import logger
from msgspec import Struct

LOG = logger


class CheckpointMetrics(Struct, frozen=True):
    """Per-transaction snapshot; ``.log()`` emits one structured METRIC line.

    Pure data — no persistence, no I/O beyond logging.
    """

    pipeline_id: str
    run_id: str
    success: bool
    duration_seconds: float
    records_processed: int
    window_start: Any
    window_end: Any
    error_type: str | None = None
    is_backfill: bool = False

    def log(self) -> None:
        throughput = (
            self.records_processed / self.duration_seconds if self.duration_seconds > 0 else 0.0
        )
        LOG.log(
            "SUCCESS" if self.success else "ERROR",
            "METRIC | pipeline={} | run={} | status={}{} | duration_s={:.3f} "
            "| records={} | throughput={:.2f}/s | window={!r}..{!r}{}",
            self.pipeline_id,
            self.run_id,
            "SUCCESS" if self.success else "FAILED",
            " (backfill)" if self.is_backfill else "",
            self.duration_seconds,
            self.records_processed,
            throughput,
            self.window_start,
            self.window_end,
            f" | error={self.error_type}" if self.error_type else "",
        )
