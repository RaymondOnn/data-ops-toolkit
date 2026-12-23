from datetime import datetime
from typing import Any

from ingest.execution import TaskExecution, TaskResult


def wrapup(execution: TaskExecution) -> None:
    context = execution.context
    spark = execution.spark

    @execution.step("update_checkpoint")
    def update_source_checkpoint(cfg: dict[str, Any]) -> None:
        from ingest.utils.sql import sql_string

        checkpoint = cfg["checkpoint"]
        table_name = checkpoint["table"]
        checkpoint_type = checkpoint["type"]
        checkpoint_value = context.values.get("next_checkpoint")

        # Nothing to update for an empty extraction.
        if checkpoint_value is None:
            return

        # Read the target table schema.
        schema_rows = spark.sql(f"DESCRIBE TABLE {table_name}").select("col_name").collect()

        table_columns = {
            row["col_name"].lower()
            for row in schema_rows
            if row["col_name"] and not row["col_name"].startswith("#")
        }

        required_columns = {
            "job_name",
            "source_name",
            "checkpoint",
            "checkpoint_type",
            "updated_at",
            "updated_by_run",
        }

        missing_columns = required_columns - table_columns

        if missing_columns:
            raise ValueError(
                f"Checkpoint table {table_name} is missing columns: {sorted(missing_columns)}"
            )

        # Create a temporary view directly through SQL.
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW checkpoint_update AS
            SELECT
                {sql_string(cfg["job_name"])} AS job_name,
                {sql_string(cfg["source_name"])} AS source_name,
                {sql_string(str(checkpoint_value))} AS checkpoint,
                {
            sql_string(checkpoint_type) if checkpoint_type is not None else "CAST(NULL AS STRING)"
        } AS checkpoint_type,
                current_timestamp() AS updated_at,
                {sql_string(context.run_id)} AS updated_by_run
        """)

        try:
            spark.sql("""
            fMERGE INTO {table_name} AS target
                USING checkpoint_update AS source
                    ON  target.job_name = source.job_name
                        AND target.source_name = source.source_name
                        AND target.updated_by_run = source.updated_by_run

            WHEN NOT MATCHED THEN
                INSERT (
                    job_name,
                    source_name,
                    checkpoint,
                    checkpoint_type,
                    updated_at,
                    updated_by_run
                )
                VALUES (
                    source.job_name,
                    source.source_name,
                    source.checkpoint,
                    source.checkpoint_type,
                    source.updated_at,
                    source.updated_by_run
                )
        """)
        finally:
            spark.sql("DROP VIEW IF EXISTS checkpoint_update")

    @execution.step("record_completion")
    def record_completion() -> TaskResult:
        execution.runtime_state.pop("dataframe", None)
        return TaskResult(
            values={
                "completed_at": datetime.now().isoformat(),
                "load_status": "SUCCESS",
            }
        )
