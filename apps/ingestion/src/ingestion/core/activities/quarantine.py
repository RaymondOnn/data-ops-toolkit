"""App-specific quarantine writers and the composition entry point.

Lives in the app because write_to_metadata depends on Metastore.
"""

from collections.abc import Callable
from pathlib import Path

import msgspec
import polars as pl
from loguru import logger

from ingestion.extras.quarantine import QuarantineGate
from ingestion.extras.quarantine.alerts import AlertHandler, log_alert
from ingestion.extras.quarantine.types import QuarantineResult

from .types import ActivityType

LOG = logger
APP_DEFAULT_ALERT_HANDLERS: tuple[AlertHandler, ...] = (log_alert,)

Writer = Callable[[str, pl.DataFrame], int]


class QuarantineContext(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """All quarantine values for one run.

    Satisfies shared_utils.quarantine.policy.QuarantinePolicy structurally.
    The gate reads the policy and path members; the writer builder reads
    the app identity members.
    """

    # --- Policy (generic; declared by QuarantinePolicy) ---

    target_error_rate: float | None = 0.05
    min_sample_size: int = 1000
    hard_count_limit: int | None = 50_000
    max_consecutive_rejects: int | None = None

    default_reason: str = "VALIDATION_FAILURE"
    """Reason applied to rejects that did not set a quarantine_reason column."""

    # --- App identity (read by build_writer) ---

    job_id: str | None = None
    run_id: str | None = None
    dataset_id: str | None = None
    activity_type: ActivityType | None = None
    source: str | None = None

    # --- App path convention ---

    data_dir: Path | None = None
    partition_key: str | None = None

    # --- Derived paths (satisfy QuarantinePolicy) ---

    @property
    def destination(self) -> Path:
        return self._require_data_dir() / "quarantine" / f"{self._require_partition_key()}.parquet"

    @property
    def buffer(self) -> Path:
        return self._require_data_dir() / "quarantine" / f"{self._require_partition_key()}.jsonl"

    @property
    def context_columns(self) -> dict[str, str]:
        """Context columns added to each partition's parquet file.

        Keys must match META.QUARANTINE_EVENTS column names. `source`
        is not included — it is passed to finalize() as `resource`.
        """
        return {
            "job_id": self.job_id or "",
            "run_id": self.run_id or "",
            "dataset_id": self.dataset_id or "",
            "activity_type": self.activity_type or "",
            "partition_date": self.partition_key or "",
            "source": self.source or "",
        }

    def _require_data_dir(self) -> Path:
        if self.data_dir is None:
            raise ValueError(
                "QuarantineContext.data_dir is not injected. "
                "Pass data_dir=... when constructing the context."
            )
        return self.data_dir

    def _require_partition_key(self) -> str:
        if self.partition_key is None:
            raise ValueError("QuarantineContext.partition_key is not set")
        return self.partition_key


__all__ = [
    # app logic (defined here)
    "APP_DEFAULT_ALERT_HANDLERS",
    "QuarantineContext",
    # shared logic (re-exported from ingestion.extras.quarantine)
    "AlertHandler",
    "QuarantineGate",
    "QuarantineResult",
]
