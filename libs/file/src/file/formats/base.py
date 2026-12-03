"""Base classes for file format handling."""

import io
import logging
from abc import ABC, abstractmethod
from typing import Any, Self

import polars as pl
from metaclasses.registry import ClassRegistry, load_package_modules
from upath import UPath

LOG = logging.getLogger(__name__)


class FormatReader(
    ABC,
    ClassRegistry,
    registry_name="FormatReaderRegistry",
    auto_key=False,
    package_paths="file.formats.readers",
):
    """Base registry and interface for file format readers."""

    def __init__(self, options: dict[str, Any] | None = None) -> None:
        self.options = options or {}

    @classmethod
    def get_reader_class(cls, format_key: str) -> type[Self]:
        """Lookup registered reader class by key/extension."""
        clean_key = format_key.lstrip(".").lower()
        return cls.get_class(clean_key)

    def _glob_files(self, path: UPath | str, pattern: str | None, default_glob: str) -> set[UPath]:
        """Discover files matching pattern or default glob using UPath."""
        upath = UPath(path)  # type: ignore
        if upath.is_file():
            return {upath}
        if pattern:
            return {p for p in upath.glob(pattern.lstrip("/")) if p.is_file()}
        if "*" in str(path):
            return {p for p in upath.parent.glob(upath.name) if p.is_file()}
        if upath.is_dir():
            return {p for p in upath.glob(default_glob) if p.is_file()}
        return set()

    @abstractmethod
    def discover(self, path: str, pattern: str | None = None) -> set[UPath]:
        """Discover matching format files."""

    @abstractmethod
    def to_df(self, path: str, **kwargs: Any) -> pl.LazyFrame:
        """Read data into a Polars LazyFrame."""

    @abstractmethod
    def to_bytwa(self, path: str, **kwargs: Any) -> io.BytesIO:
        """Read raw file bytes."""


class FormatWriter(
    ABC,
    ClassRegistry,
    registry_name="FormatWriterRegistry",
    auto_key=False,
    package_paths="file.formats.writers",
):
    """Base registry and interface for file format writers."""

    def __init__(self, options: dict[str, Any] | None = None) -> None:
        self.options = options or {}

    @classmethod
    def get_writer_class(cls, format_key: str) -> type[Self]:
        """Lookup registered writer class by key/extension."""
        clean_key = format_key.lstrip(".").lower()
        return cls.get_class(clean_key)

    @abstractmethod
    def from_df(self, df: pl.LazyFrame | pl.DataFrame, path: str) -> None:
        """Write DataFrame or LazyFrame to path."""

    @abstractmethod
    def from_bytes(self, data: bytes, path: str) -> None:
        """Write raw bytes to path."""


class FormatHandler(
    ABC,
    ClassRegistry,
    registry_name="FormatHandlerRegistry",
    auto_key=False,
    package_paths="file.formats",
):
    """Base handler for reading/writing specific file formats using UPath."""

    def __init__(self, options: dict[str, Any] | None = None) -> None:
        self.options = options or {}

    @classmethod
    def supported_extensions(cls) -> list[str]:
        """List all registered file extensions."""
        if not cls.keys():
            import libs.file.formats as formatters_pkg

            load_package_modules(formatters_pkg)

        return list(cls.keys())

    def count_rows(self, path: UPath | str) -> int:
        """Count rows using format-specific optimization."""
        result = self.to_df(path).select(pl.len()).collect()
        return int(result.item())

    def _glob_files(self, path: UPath | str, pattern: str | None, default_glob: str) -> set[UPath]:
        """Discover files matching pattern or default glob using UPath."""
        upath = UPath(path)  # type: ignore

        # 1. Single File Match
        if upath.is_file():
            return {upath}

        # 2. Pattern Match
        if pattern:
            search_pattern = pattern.lstrip("/")
            return {p for p in upath.glob(search_pattern) if p.is_file()}

        # 3. Path contains wildcards directly
        if "*" in str(path):
            parent = upath.parent
            return {p for p in parent.glob(upath.name) if p.is_file()}

        # 4. Fallback to default recursive glob on directory
        if upath.is_dir():
            return {p for p in upath.glob(default_glob) if p.is_file()}

        return set()

    @abstractmethod
    def discover(self, path: UPath | str, pattern: str | None = None) -> set[UPath]:
        """Discover files matching format."""

    @abstractmethod
    def to_df(self, path: UPath | str, **kwargs: Any) -> pl.LazyFrame:
        """Read to Polars LazyFrame."""

    @abstractmethod
    def from_df(self, df: pl.LazyFrame | pl.DataFrame, path: UPath | str) -> None:
        """Write from Polars DataFrame."""

    @abstractmethod
    def read_raw(self, path: UPath | str, **kwargs: Any) -> io.BytesIO:
        """Read raw bytes."""

    @abstractmethod
    def write_raw(self, data: bytes, path: UPath | str) -> None:
        """Write raw bytes."""

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit point. Override in subclasses if cleanup is required."""
        return
