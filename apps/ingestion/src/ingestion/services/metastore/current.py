from collections.abc import Sequence

from msgspec import Struct

from .base import Metastore


class EmptyResultSetRecord(Struct, frozen=True):
    job_id: str
    dataset_id: str
    partition_date: str
    run_id: str
    start_ts: str
    overrides: dict[str, str]


class CurrentExecution(Metastore):
    TABLE = "META.CURRENT_EXECUTION"

    def get_empty_result_sets_today(self) -> Sequence[EmptyResultSetRecord]:
        """Retrieves all SUCCESS execution history records where is_empty_result_set=True in FULL_MANIFEST."""
        where_cond = self.db.connector.where(
            [
                ("JOB_STATUS", "=", "SUCCESS"),
                ("FINAL_MANIFEST.IS_EMPTY_RESULT_SET", "=", "TRUE"),
                (
                    "toDate(LAST_UPDATED_AT_TS_LC)",
                    "=",
                    "toDate(now64(3) + INTERVAL 8 HOUR)",
                ),
            ]
        )
        query = self.db.connector.select(
            table=self.TABLE,
            fields=[
                "RUN_ID",
                "JOB_ID",
                "DATASET_ID",
                "PARTITION_DATE",
                "START_TIMESTAMP_LC",
                "RUNTIME_OVERRIDES",
            ],
            where_cond=where_cond,
        )

        rows = self._fetch_rows(query)
        if not rows:
            return []

        results: list[EmptyResultSetRecord] = []
        for r in rows:
            results.append(
                EmptyResultSetRecord(
                    run_id=str(r["RUN_ID"]),
                    job_id=str(r["JOB_ID"]),
                    dataset_id=str(r["DATASET_ID"]),
                    partition_date=str(r["PARTITION_DATE"]),
                    start_ts=str(r.get("START_TIMESTAMP_LC", "")),
                    overrides=r["RUNTIME_OVERRIDES"],
                )
            )
        return results
