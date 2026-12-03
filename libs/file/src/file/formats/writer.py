import logging

import polars as pl
import pyarrow.dataset as ds
from upath import UPath

from .base import FormatWriter

LOG = logging.getLogger(__name__)


@FormatWriter.register(["csv", "tsv", "txt"])
class CSVWriter(FormatWriter):
    """Writer for CSV and delimited text files."""

    def from_df(self, df: pl.LazyFrame | pl.DataFrame, path: str) -> None:
        dst = UPath(path)  # type: ignore
        if isinstance(df, pl.LazyFrame):
            df.sink_csv(str(dst))
        else:
            df.write_csv(str(dst))

    def from_bytes(self, data: bytes, path: str) -> None:
        UPath(path).write_bytes(data)  # type: ignore


@FormatWriter.register(["json", "jsonl", "ndjson"])
class JSONWriter(FormatWriter):
    """Writer for JSON and NDJSON files."""

    def from_df(self, df: pl.LazyFrame | pl.DataFrame, path: str) -> None:
        dst = UPath(path)  # type: ignore
        eager_df = df.collect() if isinstance(df, pl.LazyFrame) else df
        eager_df.write_json(str(dst))

    def from_bytes(self, data: bytes, path: str) -> None:
        UPath(path).write_bytes(data)  # type: ignore


@FormatWriter.register("parquet")
class ParquetWriter(FormatWriter):
    """Writer for Apache Parquet files."""

    def from_df(self, df: pl.LazyFrame | pl.DataFrame, path: str) -> None:
        resolved_dst = UPath(path)  # type: ignore
        eager_df = df.collect() if isinstance(df, pl.LazyFrame) else df

        partition_cols = self.options.get("partition_cols", [])
        compression = self.options.get("compression", "snappy")
        max_rows_per_file = self.options.get("max_rows_per_file")

        write_kwargs = {
            "data": eager_df.to_arrow(),
            "base_dir": str(resolved_dst),
            "format": "parquet",
            "filesystem": resolved_dst.fs,
            "partitioning": partition_cols,
            "file_options": ds.ParquetFileFormat().make_write_options(compression=compression),
            "existing_data_behavior": "overwrite_or_ignore",
        }

        if max_rows_per_file:
            write_kwargs["max_rows_per_file"] = max_rows_per_file
            write_kwargs["max_rows_per_group"] = min(1_048_576, max_rows_per_file)

        ds.write_dataset(**write_kwargs)

    def from_bytes(self, data: bytes, path: str) -> None:
        UPath(path).write_bytes(data)  # type: ignore
