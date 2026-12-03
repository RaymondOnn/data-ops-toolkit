"""Parsing: payload → Polars DataFrame."""

import logging
from abc import ABC, abstractmethod
from enum import StrEnum
from pathlib import Path
from typing import Any

import jmespath
import polars as pl
from jmespath.exceptions import JMESPathError
from metaclasses.registry import ClassRegistry
from msgspec import Struct, field

LOG = logging.getLogger(__name__)
# Standard JSON keys commonly used to wrap record lists across REST APIs
RECORD_KEY_CANDIDATES: tuple[str, ...] = (
    "data",
    "results",
    "items",
    "records",
    "value",
    "rows",
)

# Keys associated with pagination, envelope metadata, or OData control tags to exclude during inference
METADATA_KEY_EXCLUSIONS: set[str] = {
    "meta",
    "pagination",
    "paging",
    "info",
    "page",
}
Payload = Any


def infer_records_path(response_body: Any) -> str | None:
    """Infers the JMESPath key targeting the primary record collection (dlt-style).

    Inference Order:
    1. Direct list at payload root -> Returns None (root is array).
    2. Common top-level data array keys from RECORD_KEY_CANDIDATES.
    3. Structural Inspection: Key containing the largest list in 1st/2nd level dict,
       skipping metadata keys defined in METADATA_KEY_EXCLUSIONS or starting with '@'.
    """
    # 1. Root-level list response
    if isinstance(response_body, list):
        return None

    if not isinstance(response_body, dict):
        return None

    # 2. Standard convention key inspection
    for key in RECORD_KEY_CANDIDATES:
        val = response_body.get(key)
        if isinstance(val, list):
            return key

    # 3. Structural Inspection: Find key containing the largest list
    largest_key: str | None = None
    max_len = -1

    for k, v in response_body.items():
        # Exclude metadata envelope keys and control attributes (e.g., @odata tags)
        if k.startswith("@") or k.lower() in METADATA_KEY_EXCLUSIONS:
            continue

        if isinstance(v, list) and len(v) > max_len:
            max_len = len(v)
            largest_key = k
        elif isinstance(v, dict):
            for sub_k, sub_v in v.items():
                if sub_k.startswith("@") or sub_k.lower() in METADATA_KEY_EXCLUSIONS:
                    continue
                if isinstance(sub_v, list) and len(sub_v) > max_len:
                    max_len = len(sub_v)
                    largest_key = f"{k}.{sub_k}"

    return largest_key


class ParserType(StrEnum):
    JSON = "json"
    TABULAR = "tabular"
    CUSTOM_PYTHON = "custom_python"


class ParserConfig(Struct, kw_only=True):
    type: ParserType = ParserType.JSON
    class_path: str | None = None
    kwargs: dict[str, Any] = field(default_factory=dict)


class Parser(
    ABC, ClassRegistry, registry_name="ParserRegistry", auto_key=True, instance_cache=False
):
    @abstractmethod
    def __call__(self, payload: Any) -> pl.DataFrame: ...


@Parser.register(ParserType.JSON)
class JSONParser(Parser):
    """Parses JSON payloads into DataFrames, optionally through a JMESPath selector.

    Handles the structural edge cases real APIs produce:
      - dict body (single-item endpoint)      → single-row DataFrame
      - scalar body (e.g. {"count": 42})      → wrapped as {"value": 42}
      - list body                             → multi-row DataFrame
      - empty list                            → empty DataFrame
    """

    def __init__(self, selector: str | None = None):
        self.selector = selector
        self._expr = None
        if selector:
            try:
                self._expr = jmespath.compile(selector)
            except JMESPathError as err:
                LOG.error("Invalid JMESPath %r: %s", selector, err)
                raise

    @classmethod
    def infer(cls, body: Any) -> "JSONParser":
        return cls(selector=infer_records_path(body))

    def __call__(self, payload: Any) -> pl.DataFrame:
        if payload is None:
            return pl.DataFrame()

        target = payload
        if self._expr is not None:
            try:
                target = self._expr.search(payload)
            except Exception as err:
                LOG.warning("JMESPath %r failed: %s", self.selector, err)
                return pl.DataFrame()

        if target is None:
            return pl.DataFrame()
        if isinstance(target, dict):
            target = [target]
        if not isinstance(target, list):
            target = [{"value": target}]
        if not target:
            return pl.DataFrame()

        try:
            return pl.DataFrame(target)
        except Exception as err:
            LOG.error("Failed to build DataFrame from payload: %s", err)
            raise


@Parser.register(ParserType.TABULAR)
class TabularParser(Parser):
    """bytes / path → DataFrame via FormatHandler (CSV, Parquet, archives)."""

    def __init__(
        self,
        download_path: str | None = None,
        target_file_in_archive: str | None = None,
    ):
        self.download_path = download_path
        self.target_file_in_archive = target_file_in_archive

    def __call__(self, payload: Payload) -> pl.DataFrame:
        if isinstance(payload, (dict | list)):
            return pl.DataFrame(payload)
        if isinstance(payload, bytes):
            return self._parse_bytes(payload)
        if isinstance(payload, (str | Path)):
            return self._parse_path(str(payload))
        raise TypeError(f"TabularParser got {type(payload).__name__}")

    # --- internals --------------------------------------------------------

    def _parse_bytes(self, raw: bytes) -> pl.DataFrame:
        if self.download_path:
            saved = self._save(self.download_path, raw)
            return self._parse_path(saved, raw_bytes=raw)

        import tempfile

        with tempfile.TemporaryDirectory(prefix="api_download_") as tmp:
            name = (
                f"payload_{self.target_file_in_archive}"
                if self.target_file_in_archive
                else "payload.bin"
            )
            saved = self._save(str(Path(tmp) / name), raw)
            # FormatHandler().to_df(...).collect() materializes before tmp is deleted
            return self._parse_path(saved, raw_bytes=raw)

    def _save(self, path: str, raw: bytes) -> str:
        from file.clients.base import FileSystemClient

        fs = FileSystemClient.get_client(path)
        with fs.open(path, "wb") as f:
            f.write(raw)
        return path

    def _parse_path(self, path: str, *, raw_bytes: bytes | None = None) -> pl.DataFrame:
        from file.formats.handler import FormatHandler
        from file.skills.archive import ArchiveSkill

        is_archive = ArchiveSkill.is_supported(path) or (
            raw_bytes is not None and raw_bytes.startswith(b"PK\x03\x04")
        )
        if is_archive:
            path = self._extract_archive(path)

        return FormatHandler().to_df(path).collect()

    def _extract_archive(self, archive_path: str) -> str:
        from pathlib import PurePosixPath

        from file.clients.base import FileSystemClient
        from file.skills.archive import ArchiveSession

        fs = FileSystemClient.get_client(archive_path)
        with ArchiveSession(fs=fs, archive_path=archive_path) as session:
            contents = session.list_contents()
            if not contents:
                raise ValueError(f"Archive '{archive_path}' is empty.")
            names = [str(PurePosixPath(c["filename"])) for c in contents]
            target = self.target_file_in_archive or names[0]
            if target not in names:
                raise FileNotFoundError(f"'{target}' not in archive. Available: {names}")
            return session.extract_member(target)
