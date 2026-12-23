from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ingest.context import TaskResult
from ingest.execution import TaskExecution


def preload(execution: TaskExecution):
    context = execution.context
    spark = execution.spark

    @execution.step("add_metadata")
    def add_ingestion_metadata(runtime_state: dict[str, Any]) -> TaskResult:
        timestamp = context.values["ingestion_timestamp"]

        df = runtime_state["parsed_df"]
        df = df.withColumn("_ingested_at", F.lit(timestamp).cast("timestamp"))

        return TaskResult(runtime={"parsed_df": df})

    @execution.step("custom_preload")
    def custom_function():
        from ingest.execution import execute_step_function

        task_ctx = context.get_task(execution.task_id)
        step_config = task_ctx.steps[execution.step_id]

        return execute_step_function(
            context=context,
            step_id=execution.step_id,
            step_config=step_config,
            # builtins=BUILTIN_STEPS,
        )

    @execution.step(step_id="build_dataframe")
    def build_bronze_dataframe(
        runtime_state: dict,
        cfg: dict,
    ) -> TaskResult:
        from ingest.schema import prepare_bronze_dataframe

        df = runtime_state["dataframe"]
        target_cfg = cfg["target"]
        bronze_df = prepare_bronze_dataframe(
            df,
            source_type=cfg["source_type"],
            primary_keys=target_cfg["primary_keys"],
            metadata_columns=["_ingested_at"],
            schema_registry_path=target_cfg.get("schema_registry_path"),
        )

        return TaskResult(runtime={"dataframe": bronze_df})

    @execution.step(step_id="ensure_target_exists")
    def ensure_target_exists(
        df: DataFrame,
        target_config: dict,
    ) -> None:
        table_name = target_config["table"]
        auto_create = target_config.get("auto_create", False)

        if not spark.catalog.tableExists(table_name):
            if not auto_create:
                raise ValueError(
                    f"Target table '{table_name}' does not exist and auto_create is disabled."
                )

            # Create an empty Delta table using the prepared DataFrame schema.
            (df.limit(0).write.format("delta").saveAsTable(table_name))

            return

        # Validate the existing target schema.
        target_df = spark.table(table_name)

        expected_schema = {field.name: field.dataType.simpleString() for field in df.schema.fields}

        actual_schema = {
            field.name: field.dataType.simpleString() for field in target_df.schema.fields
        }

        if expected_schema != actual_schema:
            missing = set(expected_schema) - set(actual_schema)
            unexpected = set(actual_schema) - set(expected_schema)

            type_mismatches = {
                name: {
                    "expected": expected_schema[name],
                    "actual": actual_schema[name],
                }
                for name in expected_schema.keys() & actual_schema.keys()
                if expected_schema[name] != actual_schema[name]
            }

            raise ValueError(
                f"Target schema mismatch for '{table_name}'. "
                f"Missing columns: {sorted(missing)}. "
                f"Unexpected columns: {sorted(unexpected)}. "
                f"Type mismatches: {type_mismatches}."
            )
