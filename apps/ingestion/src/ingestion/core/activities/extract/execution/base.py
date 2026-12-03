"""Base classes for extraction strategies."""

from abc import ABC, abstractmethod
from collections.abc import Generator
from typing import Any, Generic, TypeVar

import msgspec
import polars as pl
from database.sql import SQLContext
from metaclasses.registry import ClassRegistry

from ingestion.services.contracts import Source

T_Source = TypeVar("T_Source", bound=Source)


class ExtractContext(msgspec.Struct, frozen=True):
    """Serializable container for extraction parameters."""

    resource: str
    src_connection: dict[str, Any]
    num_workers: int
    run_id: str
    partition_date: str
    job_id: str
    workspace: str  # | None = None
    monitor_params: dict[str, Any] = {}
    sql_context: SQLContext = msgspec.field(default_factory=SQLContext)
    columns: dict[str, str] = msgspec.field(default_factory=dict)
    null_if: list[str] = msgspec.field(default_factory=list)
    batch_size: int | None = None
    flatten: int = -1  # {-1: False, 0: True / All, Any other number: num_depth}
    temp_folder: str | None = None
    update_key: str | None = None
    primary_keys: str | list[str] = msgspec.field(default_factory=list)
    incremental_predicate: str | None = "1=1"
    business_rules: dict[str, pl.Expr] = msgspec.field(default_factory=dict)

    # ---- file only attributes ----
    glob: str | None = None
    last_checkpoint_value: Any = None
    # header: bool = True
    # skip_blank_lines: bool = True


class Extractor(
    ABC,
    ClassRegistry,
    Generic[T_Source],
    registry_name="ExtractorRegistry",
    auto_key=True,
    package_paths="ingestion.core.activities.extract.execution.extractor",
):
    """Abstract base class for all data extraction strategies."""

    @abstractmethod
    def extract(
        self, source: T_Source, context: ExtractContext
    ) -> Generator[tuple[pl.DataFrame, pl.DataFrame], None, None]:
        """Stream clean and quarantine DataFrames from the underlying data source.

        Args:
            source: The source service instance.
            context: The extraction parameters.

        Yields:
            Generator[tuple[pl.DataFrame, pl.DataFrame], None, None]: 2-tuple chunks of (clean_df, quarantine_df).
        """
