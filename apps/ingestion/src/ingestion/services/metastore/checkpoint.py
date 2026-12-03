from typing import Protocol, runtime_checkable

from msgspec import Struct

from .base import Metastore


class CheckpointRecord(Struct, frozen=True):
    job_id: str
    dataset_id: str
    checkpoint_type: str | None = None
    window_start: str | None = None
    window_end: str | None = None
    metadata: str | None = None
    records_processed: int = 0
    run_id: str | None = None
    partition_date: str | None = None
    is_backfill: bool = False
    created_at: str | None = None


@runtime_checkable
class CheckpointStoreReader(Protocol):
    def get_latest_checkpoint(self, job_id: str, dataset_id: str) -> CheckpointRecord | None: ...


class CheckpointStore(Metastore):
    TABLE = "META.CHECKPOINTS"

    def get_latest_checkpoint(self, job_id: str, dataset_id: str) -> CheckpointRecord | None:
        """Latest committed checkpoint for (job_id, dataset_id).

        Sorted by created_at DESC — the most recent commit point wins.
        """
        where_cond = self.db.connector.where(
            [
                ("JOB_ID", "=", job_id),
                ("DATASET_ID", "=", dataset_id),
                ("IS_BACKFILL", "=", "FALSE"),
            ]
        )
        query = f"""
            {self.db.connector.select(table=self.TABLE, where_cond=where_cond)}
            ORDER BY CREATED_AT_TS_LC DESC LIMIT 1
        """
        rows = self._fetch_rows(query)
        if not rows:
            return None

        r = rows[0]
        return CheckpointRecord(
            job_id=str(r.get("job_id", job_id)),
            dataset_id=str(r.get("dataset_id", dataset_id)),
            checkpoint_type=(str(r["checkpoint_type"]) if r.get("checkpoint_type") else None),
            window_start=str(r["window_start"]) if r.get("window_start") else None,
            window_end=str(r["window_end"]) if r.get("window_end") else None,
            metadata=str(r["metadata"]) if r.get("metadata") else None,
            records_processed=int(r.get("records_processed") or 0),
            run_id=str(r["run_id"]) if r.get("run_id") else None,
            partition_date=(str(r["partition_date"]) if r.get("partition_date") else None),
            created_at=str(r["created_at"]) if r.get("created_at") else None,
        )
