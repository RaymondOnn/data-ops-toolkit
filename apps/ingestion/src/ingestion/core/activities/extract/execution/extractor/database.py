from collections.abc import Sequence
from typing import Any

from ingestion.core.activities.extract.execution.base import ExtractContext, Extractor
from ingestion.services.database import DatabaseSource
from loguru import logger

from .data import DataExtractor

LOG = logger


@Extractor.register("database")
class DatabaseExtractor(DataExtractor[DatabaseSource]):
    """Extractor specialized for SQL databases."""

    def _get_work_units(self, source: DatabaseSource, context: ExtractContext) -> Sequence[Any]:
        """Retrieve work units from a database source.

        Args:
            source: The database service.
            context: The extraction context.

        Returns:
            list[Any]: A list of query-based work units.
        """
        if not context.resource:
            raise ValueError("Resource required for DB extractor")

        units = source.parallelize(
            context.resource,
            num_workers=context.num_workers,
            sql_context=context.sql_context,
            partition_fields=context.primary_keys,
            incremental_predicate=context.incremental_predicate,
        )
        return list(units)
