from collections.abc import Sequence
from pathlib import Path
from typing import Any

from ingestion.core.activities.extract.execution.base import ExtractContext, Extractor
from ingestion.services.file import FileSource
from loguru import logger

from .data import DataExtractor

LOG = logger


@Extractor.register("file")
class FileExtractor(DataExtractor[FileSource]):
    """Extractor specialized for filesystem-based storage."""

    def _get_work_units(self, source: FileSource, context: ExtractContext) -> Sequence[Any]:
        """Retrieve work units from a storage source.

        Args:
            source: The storage service.
            context: The extraction context.

        Returns:
            list[Any]: A list of file-based work units.
        """
        # 1. Resolve baseline target and glob filter for snapshot/standard runs
        target, pattern = self.resolve_file_params(context)

        # 2. Extract Checkpoint-generated WHERE predicate (if incremental loading is active)
        sql_where_clause = getattr(context, "incremental_predicate", None)

        # If a multi-date partition query predicate was constructed, override the pattern
        # to prevent double-filtering (pattern is now handled inside sql_where_clause)
        if sql_where_clause and "path LIKE" in sql_where_clause:
            pattern = None

        LOG.debug(
            f"Resolved file extraction params | target: '{target}' | "
            f"pattern: '{pattern}' | sql_where: '{sql_where_clause}'"
        )

        # 3. Pass target and SQL condition to parallelize for single-pass extraction
        return source.parallelize(
            target=target,
            num_workers=context.num_workers,
            filter_condition=pattern,
            sql_where=sql_where_clause,
            # archive kwargs
            # cleanup=context.tmp_cleanup,
            # temp_folder=context.task_folder,
            # data kwargs
            sql_context=context.sql_context,
            # file kwargs
            # skip_blank_lines=context.skip_blank_lines,
            # header=context.header,
        )

    @staticmethod
    def resolve_file_params(context: ExtractContext) -> tuple[str, str | None]:
        """Resolve target path and pattern for file extraction.

        Note: This method is used at extraction time, not configuration time.
        It converts the already-resolved ExtractConfig into runtime parameters.
        """
        # Use resource as target (already resolved during config)
        target = context.resource

        # Get pattern from params (set during config resolution)
        # pattern = context.params.get("file_pattern")
        glob = context.glob

        # If pattern is None and resource has wildcards, split it
        if not glob and target and ("*" in target or "?" in target):
            # This handles cases where resource might still contain wildcards
            path = Path(target)
            target = str(path.parent) if path.parent != path else "."
            glob = path.name

        if glob:
            glob = glob.format(partition_date=context.partition_date)

        LOG.debug(f"Resolved target: {target}, pattern: {glob}")
        return target, glob
