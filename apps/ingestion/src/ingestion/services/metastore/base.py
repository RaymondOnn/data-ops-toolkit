"""Metadata Repository for the Ingestion App.

Encapsulates all database interactions with the metadata database (state store,
timeout monitor, checkpoints, schema evolution) using ServiceFactory internally.
All queries are compiled dynamically using DatabaseConnector's SQLCompiler.
"""

from collections.abc import Generator
from functools import cached_property
from pathlib import Path
from typing import Any

import polars as pl
from ingestion.services.connectors.database import DatabaseService
from ingestion.services.connectors.factory import ServiceFactory
from ingestion.services.metastore.types import MetastoreTables, get_metastore_tables
from loguru import logger

LOG = logger


class Metastore:
    """Single repository encapsulating all metadata database operations.

    Accepts connection kwargs (or configuration dict) and internally leverages
    ServiceFactory to obtain and reuse the database service instance.
    """

    def __init__(self, **conn_kwargs: Any) -> None:
        """Start the repository with connection configuration."""
        self._connection_kwargs = conn_kwargs
        self._db_service: Any = None

    @property
    def db(self) -> "DatabaseService":
        """Lazy-loaded database service handle retrieved via ServiceFactory."""
        if self._db_service is None:
            LOG.debug("Initializing metadata DB service via ServiceFactory")
            service = ServiceFactory.get(**self._connection_kwargs)
            assert isinstance(
                service, DatabaseService
            ), f"Expected DatabaseService, got {type(service)}"
            self._db_service = service
        return self._db_service

    @cached_property
    def tables(self) -> MetastoreTables:
        """Table references for this metastore, derived from its connection config."""
        return get_metastore_tables(self._connection_kwargs)

    # Helper method to execute single scalar queries via Polars fetch_df
    def _fetch_scalar(self, query: str) -> Any | None:
        """Executes a query and returns the first column value of the first row."""
        try:
            df = next(self.db.fetch_df(query), None)
            if df is not None and not df.is_empty():
                return df.item(0, 0)
            return None
        except StopIteration:
            return None

    # Helper method to execute queries returning list of dict rows
    def _fetch_rows(self, query: str) -> list[dict[str, Any]]:
        """Executes a query and returns all rows as a list of dictionaries."""
        rows: list[dict[str, Any]] = []
        for df_batch in self.db.fetch_df(query):
            rows.extend(df_batch.to_dicts())
        return rows

    # =========================================================================
    # 1. State Store Operations
    # =========================================================================

    def get_table_schema(self, table_name: str = "META.EXECUTION_LOG") -> pl.DataFrame:
        """Retrieves column schema metadata for a table using SQLCompiler catalog rules."""
        return self.db.connector.get_schema(table_name)

    def bulk_load_parquet(self, table_name: str, stage_dir: Path) -> None:
        """Streams staged Parquet files into the metadata table via DatabaseConnector."""
        # Retrieve target table schema
        schema_df = self.get_table_schema(table_name)

        # Extract column names from the schema DataFrame
        columns = (
            schema_df["column_name"].to_list()
            if not schema_df.is_empty() and "column_name" in schema_df.columns
            else None
        )

        self.db.connector.copy_from_file(
            table=table_name,
            source_dir=str(stage_dir),
            file_format="parquet",
            columns=columns,
        )

    def fetch_daemon_task_records(self) -> Generator[pl.DataFrame, None, None]:
        """Yields DataFrame batches for active daemon task polling."""
        sql = self.db.connector.select(table="META.DAEMON_TASK_POLL")
        yield from self.db.fetch_df(sql)
