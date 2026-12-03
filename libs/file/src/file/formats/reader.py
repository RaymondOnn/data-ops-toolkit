import io
import logging
import re
from typing import Any

import polars as pl
from lxml import etree  # type: ignore
from upath import UPath

from .base import FormatReader

LOG = logging.getLogger(__name__)


# libs/file/formats/readers/csv.py
@FormatReader.register(["csv", "tsv", "txt"])
class CSVReader(FormatReader):
    def discover(self, path: UPath | str, pattern: str | None = None) -> set[UPath]:
        return self._glob_files(path, pattern, "**/*.[ct][sx][vt]")

    def to_df(self, path: UPath | str, **kwargs: Any) -> pl.LazyFrame:
        files = [str(f) for f in self.discover(path)]
        if not files:
            return pl.LazyFrame()
        return pl.scan_csv(
            files,
            has_header=kwargs.get("header", False),
            encoding=kwargs.get("encoding", "utf-8"),
            storage_options=self.options,
        )

    def to_bytes(self, path: UPath | str, **kwargs: Any) -> io.BytesIO:
        files = self.discover(path)
        if not files:
            return io.BytesIO(b"")
        return io.BytesIO(b"".join(f.read_bytes() for f in files))


@FormatReader.register(["json", "jsonl", "ndjson"])
class JSONReader(FormatReader):
    """Reader for JSON and NDJSON files."""

    def discover(self, path: str, pattern: str | None = None) -> set[UPath]:
        return self._glob_files(path, pattern, "**/*.json*")

    def to_df(self, path: str, **kwargs: Any) -> pl.LazyFrame:
        files = sorted(self.discover(path))
        if not files:
            return pl.LazyFrame()

        first_file = files[0]
        if self._is_ndjson(first_file):
            return pl.scan_ndjson([str(f) for f in files], storage_options=self.options)

        # Standard JSON array read
        dfs = [pl.read_json(str(f)) for f in files]
        return pl.concat([df.lazy() for df in dfs]) if dfs else pl.LazyFrame()

    def to_bytes(self, path: str, **kwargs: Any) -> io.BytesIO:
        encoding = kwargs.get("encoding", "utf-8")
        files = self.discover(path)
        if not files:
            return io.BytesIO(b"")

        combined = b""
        for f in files:
            raw = f.read_bytes()
            content = raw.decode(encoding, errors="ignore")
            cleaned = re.sub(r",\s*([\]}])", r"\1", content)
            combined += cleaned.encode(encoding)

        return io.BytesIO(combined)

    def _is_ndjson(self, file_path: UPath) -> bool:
        if file_path.suffix in [".ndjson", ".jsonl"]:
            return True

        try:
            with file_path.open("rb") as f:
                chunk = f.read(2048).strip()
                return chunk.startswith(b"{")
        except (OSError, UnicodeError):
            return False


@FormatReader.register("parquet")
class ParquetReader(FormatReader):
    """Reader for Apache Parquet files."""

    def discover(self, path: str, pattern: str | None = None) -> set[UPath]:
        return self._glob_files(path, pattern, "**/*.parquet")

    def to_df(self, path: str, pattern: str | None = None, **kwargs: Any) -> pl.LazyFrame:
        target = UPath(path)  # type: ignore

        scan_opts: dict[str, Any] = {
            "hive_partitioning": True,
            **self.options,
            **kwargs,
        }

        if (
            "storage_options" not in scan_opts
            and hasattr(self, "options")
            and (storage_opts := self.options.get("storage_options"))
        ):
            scan_opts["storage_options"] = storage_opts

        for write_only_key in ("partition_cols", "compression", "max_rows_per_file"):
            scan_opts.pop(write_only_key, None)

        if target.is_file():
            scan_opts.setdefault("hive_partitioning", False)
            return pl.scan_parquet(str(target), **scan_opts)

        glob_pattern = pattern or "**/*.parquet"
        scan_path = str(target / glob_pattern)

        if not self.discover(path, pattern=pattern):
            LOG.warning(f"No Parquet files found matching '{glob_pattern}' under: {path}")
            return pl.LazyFrame()

        return pl.scan_parquet(scan_path, **scan_opts)

    def to_bytes(self, path: str, **kwargs: Any) -> io.BytesIO:
        files = self.discover(path)
        if not files:
            return io.BytesIO(b"")

        combined = b""
        for f in files:
            combined += f.read_bytes()

        return io.BytesIO(combined)


@FormatReader.register("xml")
class XMLReader(FormatReader):
    """Reader for XML files."""

    def discover(self, path: str, pattern: str | None = None) -> set[UPath]:
        return self._glob_files(path, pattern, "**/*.xml")

    def _parse_xml_stream(self, buffer: io.BytesIO, row_tag: str) -> list[dict[str, str]]:
        records = []
        context = etree.iterparse(buffer, events=("end",), tag=row_tag)

        for _, elem in context:
            record = {}
            for child in elem:
                if child.text:
                    record[child.tag] = child.text.strip()
            if record:
                records.append(record)

            elem.clear()
            while elem.getprevious() is not None:
                del elem.getparent()[0]

        return records

    def to_df(self, path: str, **kwargs: Any) -> pl.LazyFrame:
        row_tag = kwargs.get("row_tag") or self.options.get("row_tag")
        if not row_tag:
            raise ValueError("XMLReader requires 'row_tag' option")

        files = self.discover(path)
        if not files:
            return pl.LazyFrame()

        dfs = []
        for f in files:
            buffer = self.to_bytes(str(f))
            records = self._parse_xml_stream(buffer, row_tag=row_tag)
            if records:
                dfs.append(pl.DataFrame(records))

        return pl.concat([df.lazy() for df in dfs]) if dfs else pl.LazyFrame()

    def to_bytes(self, path: str, **kwargs: Any) -> io.BytesIO:
        encoding = kwargs.get("encoding", "utf-8")
        files = self.discover(path)
        if not files:
            return io.BytesIO(b"")

        combined = b""
        for f in files:
            raw = f.read_bytes().decode(encoding, errors="ignore")
            cleaned = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", raw)
            combined += cleaned.encode(encoding)

        return io.BytesIO(combined)
