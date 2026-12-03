from typing import Protocol, runtime_checkable

from .base import Metastore


@runtime_checkable
class ExecutionHistoryReader(Protocol):
    def fetch_p95_stage_durations(
        self, job_id: str, dataset_id: str, stages: list[str]
    ) -> dict[str, dict[str, float]]: ...


class ExecutionHistory(Metastore):
    TABLE = "META.EXECUTION_HISTORY"

    def fetch_p95_stage_durations(
        self, job_id: str, dataset_id: str, stages: list[str]
    ) -> dict[str, dict[str, float]]:
        """Fetches p95 execution durations and sample counts for a job and dataset."""
        if not stages:
            return {}

        where_cond = self.db.connector.where(
            [
                ("JOB_STATUS", "=", "SUCCESS"),
                ("JOB_ID", "=", job_id),
                ("DATASET_ID", "=", dataset_id),
                ("JOB_ID", "IN", stages),
                "START_TIMESTAMP_LC > now() - INTERVAL 30 DAY",
            ]
        )

        subquery = self.db.connector.select(
            table=self.TABLE,
            fields=[
                "JOB_ID",
                "dateDiff('second', START_TIMESTAMP_LC, END_TIMESTAMP_LC) AS duration",
            ],
            where_cond=where_cond,
        )

        query = f"""
            SELECT
                JOB_ID AS stage,
                PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration) AS p95_duration,
                COUNT(*) AS sample_count
            FROM ({subquery}) AS t
            GROUP BY JOB_ID
        """

        results = {}
        for row in self._fetch_rows(query):
            results[str(row["stage"])] = {
                "p95": float(row["p95_duration"]),
                "sample_count": int(row.get("sample_count", 0)),
            }
        return results
