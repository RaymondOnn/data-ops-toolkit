from pathlib import Path
from typing import Protocol, runtime_checkable

from loguru import logger

from .base import Metastore

LOG = logger


@runtime_checkable
class QuarantineStoreWriter(Protocol):
    def load_quarantine_events(self, directory: Path) -> str | None: ...


class QuarantineStore(Metastore):
    TABLE = "META.QUARANTINE_ROWS"

    def load_quarantine_events(self, directory: Path) -> str | None:
        """Bulk-load every partition's quarantine parquet from `directory`.

        The parquets are expected to have the 9-column shape produced by
        QuarantineGate.finalize (quarantine_reason, quarantine_timestamp,
        raw_data, job_id, run_id, dataset_id, stage, partition_date,
        source).

        Returns None on success or when `directory` has no parquets.
        Returns an error string on failure — the caller records it on
        the run result rather than raising, so a metadata DB outage does
        not fail the extract. The parquets remain on disk for retry.
        """
        parquet_files = list(directory.glob("*.parquet"))
        if not parquet_files:
            LOG.debug(f"Quarantine: no parquet files in {directory}, skipping load")
            return None

        try:
            self.bulk_load_parquet(self.TABLE, directory)
            LOG.info(f"Quarantine: loaded {len(parquet_files)} parquet file(s) into {self.TABLE}")
            return None
        except Exception as e:
            LOG.exception("Quarantine bulk load failed")
            return f"{type(e).__name__}: {e}"
