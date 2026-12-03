"""Orchestrator for reading, writing, and converting between file formats."""

from pathlib import Path
from typing import Any

import polars as pl

from .base import FormatReader, FormatWriter


class FormatHandler:
    """Unified orchestrator for format reading, writing, and conversion."""

    def __init__(
        self,
        reader_format: str | None = None,
        writer_format: str | None = None,
        reader_options: dict[str, Any] | None = None,
        writer_options: dict[str, Any] | None = None,
    ) -> None:
        self.reader_format = reader_format
        self.writer_format = writer_format

        # Leverage ClassRegistry.create() directly
        self.reader: FormatReader | None = (
            FormatReader.create(reader_format, options=reader_options) if reader_format else None
        )
        self.writer: FormatWriter | None = (
            FormatWriter.create(writer_format, options=writer_options) if writer_format else None
        )

    def _get_reader(self, path: str) -> FormatReader:
        if self.reader:
            return self.reader

        ext = Path(path).suffix.lstrip(".")
        if not ext:
            raise ValueError(f"Cannot infer reader format from path '{path}' without extension.")
        return FormatReader.create(ext)

    def _get_writer(self, path: str) -> FormatWriter:
        if self.writer:
            return self.writer

        ext = Path(path).suffix.lstrip(".")
        if not ext:
            raise ValueError(f"Cannot infer writer format from path '{path}' without extension.")
        return FormatWriter.create(ext)

    def to_df(self, path: str, **kwargs: Any) -> pl.LazyFrame:
        """Reads data into a Polars LazyFrame."""
        return self._get_reader(path).to_df(path, **kwargs)

    def from_df(self, df: pl.LazyFrame | pl.DataFrame, path: str) -> None:
        """Writes a DataFrame/LazyFrame using the configured writer."""
        self._get_writer(path).from_df(df, path)

    def convert(
        self,
        src_path: str,
        dst_path: str,
        read_kwargs: dict[str, Any] | None = None,
    ) -> None:
        """Streaming conversion from reader format to writer format."""
        reader = self._get_reader(src_path)
        writer = self._get_writer(dst_path)

        lazy_df = reader.to_df(src_path, **(read_kwargs or {}))
        writer.from_df(lazy_df, dst_path)

    def count_rows(self, path: str) -> int:
        """Counts total rows in a source file/directory."""
        return int(self.to_df(path).select(pl.len()).collect().item())
