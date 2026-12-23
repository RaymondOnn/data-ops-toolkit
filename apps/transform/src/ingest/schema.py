import json
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class SchemaRegistry:
    """Stores the accepted source schema for one ingestion pipeline."""

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def load(self) -> dict[str, Any] | None:
        if not self.path.exists():
            return None

        return json.loads(self.path.read_text())

    def save(self, df: DataFrame, excluded_columns: set[str]) -> dict:
        schema = {
            field.name: field.dataType.json()
            for field in df.schema.fields
            if field.name not in excluded_columns
        }

        self.path.parent.mkdir(parents=True, exist_ok=True)

        temp_path = self.path.with_suffix(".tmp")
        temp_path.write_text(json.dumps(schema, indent=2))
        temp_path.replace(self.path)

        return schema

    def get_or_create(
        self,
        df: DataFrame,
        excluded_columns: set[str],
    ) -> dict:
        schema = self.load()

        if schema is None:
            schema = self.save(df, excluded_columns)

        return schema


RESCUED_COLUMN = "_rescued_data"
CORRUPT_COLUMN = "_corrupted_row"
SOURCE_COLUMN = "_source_data"


def _col(name: str):
    """Safely reference a Spark column, including special characters."""
    escaped = name.replace("`", "``")
    return F.col(f"`{escaped}`")


def _schema_type_map(df: DataFrame) -> dict[str, str]:
    return {field.name: field.dataType.json() for field in df.schema.fields}


def prepare_bronze_dataframe(
    df: DataFrame,
    *,
    source_type: str,
    primary_keys: list[str],
    metadata_columns: list[str],
    schema_registry_path: str | None = None,
) -> DataFrame:
    if df.isStreaming and source_type != "file":
        raise ValueError("Only file sources support streaming in this implementation.")

    diagnostic_columns = {
        RESCUED_COLUMN,
        CORRUPT_COLUMN,
        "_corrupt_record",
    }

    excluded_columns = set(primary_keys) | set(metadata_columns) | diagnostic_columns

    available_columns = set(df.columns)

    # Primary keys must always exist.
    missing_keys = set(primary_keys) - available_columns
    if missing_keys:
        raise ValueError(f"Missing primary key columns: {sorted(missing_keys)}")

    # Metadata columns must exist when configured.
    missing_metadata = set(metadata_columns) - available_columns
    if missing_metadata:
        raise ValueError(f"Missing metadata columns: {sorted(missing_metadata)}")

    current_schema = _schema_type_map(df)

    # Auto Loader already handles schema comparison and rescue.
    if source_type == "file":
        accepted_columns = [name for name in df.columns if name not in excluded_columns]

        rescued_columns = []

    # JDBC and API use our own schema registry.
    elif source_type in {"jdbc", "api"}:
        if not schema_registry_path:
            raise ValueError("schema_registry_path is required for JDBC and API.")

        registry = SchemaRegistry(schema_registry_path)

        baseline = registry.get_or_create(
            df,
            excluded_columns,
        )

        accepted_columns = [
            name
            for name, data_type in baseline.items()
            if name in current_schema and current_schema[name] == data_type
        ]

        rescued_columns = [
            name
            for name in current_schema
            if name not in excluded_columns and name not in accepted_columns
        ]

    else:
        raise ValueError(f"Unsupported source type: {source_type}")

    # Build source payload.
    if accepted_columns:
        source_data = F.to_variant_object(F.struct(*[_col(c) for c in accepted_columns]))
    else:
        source_data = F.expr("parse_json('{}')")

    # Build rescued payload.
    existing_rescued = (
        _col(RESCUED_COLUMN).cast("string")
        if RESCUED_COLUMN in available_columns
        else F.lit(None).cast("string")
    )

    if rescued_columns:
        new_rescued = F.to_json(
            F.struct(*[_col(c) for c in rescued_columns]),
            options={"ignoreNullFields": "false"},
        )

        rescued_data = F.coalesce(
            existing_rescued,
            new_rescued,
        )
    else:
        rescued_data = existing_rescued

    # Preserve corrupt records.
    corrupt_name = next(
        (
            name
            for name in (
                CORRUPT_COLUMN,
                "_corrupt_record",
            )
            if name in available_columns
        ),
        None,
    )

    corrupt_data = _col(corrupt_name).cast("string") if corrupt_name else F.lit(None).cast("string")

    return df.select(
        *[_col(name).cast("string").alias(name) for name in primary_keys],
        *[_col(name) for name in metadata_columns],
        source_data.alias(SOURCE_COLUMN),
        rescued_data.alias(RESCUED_COLUMN),
        corrupt_data.alias(CORRUPT_COLUMN),
    )
