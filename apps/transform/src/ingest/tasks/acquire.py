import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingest.context import (
    TaskResult,
    TaskState,
)
from ingest.execution import TaskExecution
from ingest.utils.sql import execute_sql_file

SourceReader = Callable[
    [SparkSession, dict[str, Any], Any],
    DataFrame,
]


def read_files(
    spark: SparkSession,
    config: dict[str, Any],
    checkpoint: Any = None,
) -> DataFrame:
    from ingest.utils.file import validate_data_files

    validate_data_files(
        files=config["files"],
        file_format=config["format"],
        quarantine_dir=config["quarantine_dir"],
    )

    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", config["format"])
        .option("cloudFiles.schemaLocation", config["schema_location"])
        .option("cloudFiles.inferColumnTypes", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .option("columnNameOfCorruptRecord", "_corrupted_row")
        .option("mode", "PERMISSIVE")
        .options(**config.get("options", {}))
        .load(config["landing_dir"])
    )


def read_jdbc(
    spark: SparkSession,
    config: dict[str, Any],
    checkpoint: Any = None,
) -> DataFrame:
    query = config["query"]

    if checkpoint is not None:
        query = query.format(
            checkpoint=checkpoint,
        )

    return (
        spark.read.format("jdbc")
        .options(**config["options"])
        .option("dbtable", f"({query}) AS source_query")
        .load()
    )


# --- ADAPTER 3: REST APIs (Paginated Fetch -> DataFrame) ---
def get_nested_value(data: dict, path: str) -> Any:
    for key in path.split("."):
        data = data[key]
    return data


def read_api(
    spark: SparkSession,
    config: dict[str, Any],
    checkpoint: Any = None,
) -> DataFrame:
    import requests
    from databricks.sdk.runtime import dbutils

    auth = config.get("auth", {})
    headers = {}

    if auth.get("type") == "bearer":
        token = dbutils.secrets.get(
            scope=auth["secret_scope"],
            key=auth["secret_key"],
        )
        headers["Authorization"] = f"Bearer {token}"

    params = config.get("params", {}).copy()

    checkpoint_param = config.get("checkpoint_param")
    if checkpoint is not None and checkpoint_param:
        params[checkpoint_param] = checkpoint

    pagination = config.get("pagination", {})
    records_path = pagination.get("records_path", "data")
    next_url_path = pagination.get("next_url_path", "next_page_url")

    records = []
    next_url = config["url"]

    with requests.Session() as session:
        while next_url:
            response = session.get(
                next_url,
                headers=headers,
                params=params,
                timeout=config.get("timeout", 30),
            )
            response.raise_for_status()

            payload = response.json()
            records.extend(get_nested_value(payload, records_path))

            try:
                next_url = get_nested_value(payload, next_url_path)
            except (KeyError, TypeError):
                next_url = None

            # Next-page URL already contains the query parameters.
            params = {}

    if not records:
        raise ValueError(
            "API returned no records. Provide an explicit schema "
            "if empty results are valid for this source."
        )

    rdd = spark.sparkContext.parallelize([json.dumps(record) for record in records])

    return spark.read.json(rdd)


# Registry mapping source_type -> Reader Function
READER_REGISTRY: dict[str, SourceReader] = {
    "file": read_files,
    "jdbc": read_jdbc,
    "api": read_api,
}


def acquire(execution: TaskExecution):
    context = execution.context
    spark = execution.spark

    @execution.step("retrieve_checkpoint", value_key="current_checkpoint")
    def retrieve_checkpoint(
        table_name: str,
        job_name: str,
        source_name: str,
    ) -> str | None:
        execute_sql_file(
            spark=spark,
            filename="sql/checkpoints.sql",
        )

        rows = (
            spark.table(table_name)
            .where((F.col("job_name") == job_name) & (F.col("source_name") == source_name))
            .orderBy(F.col("updated_at").desc())
            .limit(2)
            .collect()
        )

        if len(rows) == 0:
            return None

        return rows[0]["checkpoint"]

    @execution.step("set_ingestion_timestamp")
    def set_ingestion_timestamp() -> str:
        timestamp = context.values.get("ingestion_timestamp")
        if timestamp is None:
            timestamp = datetime.now(UTC).isoformat()
            context.values["ingestion_timestamp"] = timestamp

        return timestamp

    @execution.step(
        step_id="run_extraction",
        runtime_outputs=("extracted_df",),
    )
    def run_extraction(
        config: dict[str, Any],
        checkpoint: Any = None,
    ) -> TaskResult:
        source_config = config["source"]
        source_type = source_config["type"]

        try:
            reader_fn = READER_REGISTRY[source_type]
        except KeyError:
            raise ValueError(f"Unsupported source type: {source_type}") from None

        df = reader_fn(execution.spark, source_config, checkpoint)

        return TaskResult(runtime={"extracted_df": df})

    @execution.step(step_id="record_extraction")
    def record_extraction(
        task_state: TaskState,
        source_type: str,
        source_format: str,
        source_path: str | None = None,
    ) -> TaskResult:
        from datetime import datetime

        df = task_state.runtime.get("extracted_df")

        if df is None:
            raise RuntimeError("Extraction DataFrame not found in task runtime state.")

        metadata = {
            "source_type": source_type,
            "source_format": source_format,
            "source_path": source_path,
            "is_streaming": df.isStreaming,
            "schema": df.schema.jsonValue(),
            "extracted_at": datetime.now(UTC).isoformat(),
        }

        return TaskResult(
            values={
                "ingestion_timestamp": datetime.now(UTC).isoformat(),
                "extraction": metadata,
            }
        )
