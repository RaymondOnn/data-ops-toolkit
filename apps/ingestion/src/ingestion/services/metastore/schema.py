from collections.abc import Sequence
from typing import Protocol, runtime_checkable

from ingestion.utils.constants import STRIP_TZ_FOR_DB
from msgspec import Struct
from utils.dates import current_timestamp

from .base import Metastore


class SchemaChangeRecord(Struct, frozen=True):
    dataset_id: str
    schema_json: str
    applied_at: str


@runtime_checkable
class SchemaChangeRecorder(Protocol):
    def record_schema_change(
        self,
        *,
        target_table: str,
        action: str,  # "CREATE_TABLE", "ADD_COLUMN", etc.
        run_id: str | None = None,
        column_name: str | None = None,
        data_type: str | None = None,
        schema_json: dict[str, str] | None = None,
    ) -> None: ...


class SchemaEvolutionLog(Metastore):
    TABLE = "META.SCHEMA_EVOLUTION_LOG"

    def record_schema_change(
        self,
        *,
        target_table: str,
        action: str,  # "CREATE_TABLE", "ADD_COLUMN", etc.
        run_id: str | None = None,
        column_name: str | None = None,
        data_type: str | None = None,
        schema_json: dict[str, str] | None = None,
    ) -> None:
        """Inspects table schema using `DESCRIBE TABLE` and records the evolution event into META.SCHEMA_CHANGES."""

        data = [
            {
                "RUN_ID": f"'{run_id}'",
                "TARGET_TABLE": target_table,
                "ACTION": action,
                "COLUMN_NAME": column_name,
                "DATA_TYPE": data_type,
                "SCHEMA": schema_json,
                "EXECUTED_AT_LC": current_timestamp(naive=STRIP_TZ_FOR_DB).isoformat(sep=" "),
            }
        ]

        sql = self.db.connector.build_sql(operation="insert", table_name=self.TABLE, records=data)
        self.db.connector.db.command(sql)

    def get_schema_changes_today(self) -> Sequence[SchemaChangeRecord]:
        """Retrieves all schema change records that have not yet been notified."""
        where_cond = self.db.connector.where(
            [("toDate(EXECUTED_AT_LC)", "=", "toDate(now64(3) + INTERVAL 8 HOUR)")]
        )
        query = f"""
            {self.db.connector.select(table=self.TABLE, where_cond=where_cond)}
            ORDER BY executed_at ASC
        """

        rows = self._fetch_rows(query)
        if not rows:
            return []

        return [
            SchemaChangeRecord(
                dataset_id=str(r["dataset_id"]),
                schema_json=str(r.get("schema_json", "")),
                applied_at=str(r.get("executed_at", "")),
            )
            for r in rows
        ]
