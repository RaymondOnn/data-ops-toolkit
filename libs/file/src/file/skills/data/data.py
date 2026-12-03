import hashlib
import logging
from collections.abc import Generator
from contextlib import ExitStack
from pathlib import Path
from typing import Any, Self

import msgspec
import polars as pl
import pyarrow as pa
from database.clients.duckdb import DuckDBClient
from database.sql import SelectQueryContext, SQLCompiler, SQLContext
from file.clients.base import FileSystemClient
from file.formats.base import FormatHandler
from file.skills.archive import ArchiveSkill
from file.skills.base import FileSkill
from file.utils import get_file_ext

from .unit import (
    ReadUnit,
    concat_lazy_frames,
    drop_rejects,
    fetch_csv_rejects,
    plan_read_units,
)

LOG = logging.getLogger(__name__)

_ARCHIVE_SEP = "!!"


@FileSkill.register(key="data")
class FileReader(FileSkill):
    """High-volume file I/O + archive virtualization on top of DuckDB.

    Notes:
    - Uses fsspec so the same ingestion logic works across S3, Azure, and local.
    - Archive paths use explicit `!!` syntax (see `format_archive_path`) rather
      than `::`, which is friendlier to structured configs.
    - INVARIANT: frames returned from `extract` are backed by in-memory Arrow
      data. Archive temp files are wiped when `extract` returns, so scans must
      be fully materialized before then. Do not make `_read_unit` truly lazy
      without moving archive lifetime management to the caller.
    """

    dependencies = ("archive",)

    def __init__(self, fs: FileSystemClient, archive: ArchiveSkill, **conn_kwargs):
        self.fs = fs
        self.db = DuckDBClient(**conn_kwargs)
        self.sql = SQLCompiler(dialect="duckdb")

        self._archive = archive
        self._register_fsspec()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @property
    def archive(self) -> ArchiveSkill:
        return self._archive

    # ------------------------------------------------------------------
    # DuckDB wiring
    # ------------------------------------------------------------------

    def _register_fsspec(self) -> None:
        """Register fsspec handles with DuckDB for non-local protocols."""
        try:
            protocol = self.fs.fs.protocol
            if isinstance(protocol, tuple):
                protocol = protocol[0]
            if protocol not in ("file", "local"):
                self.db.conn.register_filesystem(self.fs.fs)
                LOG.debug("Registered fsspec filesystem protocol: %s", protocol)
        except Exception as e:  # pragma: no cover - best-effort
            LOG.warning("Could not register fsspec filesystem: %s", e)

    def _convert_format(
        self,
        source_path: str,
        target_path: str,
        source_format: str = "csv",
        target_format: str = "parquet",
        partition_cols: list[str] | None = None,
    ) -> None:
        """Convert files via DuckDB COPY (optional Hive partitioning)."""
        src = self.fs.resolve(source_path)
        dst = self.fs.resolve(target_path)

        # Reuse the same source resolution as reads so formats stay consistent
        # (and paths are quoted/escaped in one place).
        source_expr = self.db.resolve_source_expr(
            file_paths=[src], ext=source_format.lower(), rejects_table=None
        )

        options = [f"FORMAT '{target_format.upper()}'"]
        if partition_cols:
            # Identifiers, not string literals.
            cols = ", ".join('"' + c.replace('"', '""') + '"' for c in partition_cols)
            options.append(f"PARTITION_BY ({cols})")

        dst_q = "'" + dst.replace("'", "''") + "'"
        sql = f"COPY (SELECT * FROM {source_expr}) TO {dst_q} ({', '.join(options)})"
        LOG.info("Converting %s -> %s (format=%s)", src, dst, target_format)
        self.db.command(sql)

    # ------------------------------------------------------------------
    # SQL context hydration
    # ------------------------------------------------------------------

    @staticmethod
    def _hydrate_sql_context(ctx: SQLContext, source_expr: str) -> SQLContext:
        """Bind `source_expr` into the first unbound CTE, main query, or a new main.

        Convention: when CTEs are supplied, the *first* CTE is treated as the raw
        source read and is filled in with the file source if left empty. Otherwise
        the `main` block is filled in, or a default `main` is created.

        A raw `ctx.sql` override is always respected unchanged.
        """
        if ctx.sql:
            return ctx

        if ctx.ctes:
            first = ctx.ctes[0]
            if first.from_table or first.sql:
                return ctx  # already bound; leave alone
            hydrated = msgspec.structs.replace(first, from_table=source_expr)
            return msgspec.structs.replace(ctx, ctes=[hydrated, *ctx.ctes[1:]])

        if ctx.main and (ctx.main.from_table or ctx.main.sql):
            return ctx

        main = ctx.main or SelectQueryContext()
        main = msgspec.structs.replace(main, from_table=source_expr)
        return msgspec.structs.replace(ctx, main=main)

    # ------------------------------------------------------------------
    # Arrow -> Polars helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _to_lazy(source: Any) -> pl.LazyFrame:
        """Normalize Arrow Table / RecordBatchReader / batch-iterable -> LazyFrame.

        Note: generators are drained eagerly here (see class INVARIANT).
        """
        if isinstance(source, pa.Table | pa.RecordBatchReader):
            result = pl.from_arrow(source)
        else:
            batches = list(source)
            if not batches:
                return pl.LazyFrame()
            result = pl.from_arrow(pa.Table.from_batches(batches))
        if isinstance(result, pl.Series):
            result = result.to_frame()
        return result.lazy()

    @classmethod
    def _read_limited(
        cls,
        reader: Generator[pa.RecordBatch, None, None],
        limit: int,
    ) -> tuple[pl.LazyFrame, int]:
        """Consume `reader` until `limit` rows are collected; return (frame, rows)."""
        if limit <= 0:
            reader.close()
            return pl.LazyFrame(), 0

        batches: list[pa.RecordBatch] = []
        rows = 0
        for batch in reader:
            take = min(batch.num_rows, limit - rows)
            batches.append(batch if take == batch.num_rows else batch.slice(0, take))
            rows += take
            if rows >= limit:
                reader.close()
                break

        if not batches:
            return pl.LazyFrame(), 0
        return cls._to_lazy(pa.Table.from_batches(batches)), rows

    # ------------------------------------------------------------------
    # Read / extract
    # ------------------------------------------------------------------

    def _scan_unit(
        self,
        unit: ReadUnit,
        remaining_limit: int | None,
        sql_context: SQLContext | None,
        table_alias: str,
        chunk_size: int,
    ) -> tuple[pl.LazyFrame, int | None]:
        """Run the DuckDB scan for one unit; return (clean, updated_limit)."""
        source_expr = self.db.resolve_source_expr(
            file_paths=unit.files,
            ext=unit.ext,
            rejects_table=unit.rejects_table,
        )
        self.db.register_view(table_alias, source_expr, is_expression=True)

        if sql_context is None:
            ctx = SQLContext(main=SelectQueryContext(from_table=table_alias))
        else:
            ctx = self._hydrate_sql_context(sql_context, table_alias)

        query = self.sql.compile_context(ctx)
        LOG.debug("Streaming via DuckDB: %s", query)

        reader = self.db.query(query, chunk_size=chunk_size)
        if remaining_limit is None:
            return self._to_lazy(reader), None

        clean, rows = self._read_limited(reader, remaining_limit)
        return clean, remaining_limit - rows

    def _read_unit(
        self,
        unit: ReadUnit,
        remaining_limit: int | None,
        sql_context: SQLContext | None,
        table_alias: str,
        chunk_size: int,
    ) -> tuple[pl.LazyFrame, pl.LazyFrame, int | None]:
        """Execute a single ReadUnit and return (clean, quarantine, updated_limit).

        Caveat: if `limit` stops the scan early, the rejects table only covers
        the portion of the file that was actually scanned.
        """
        LOG.info(
            "Streaming %d file(s) (type=%r) via DuckDB (chunk_size=%d).",
            len(unit.files),
            unit.ext,
            chunk_size,
        )
        try:
            clean, next_limit = self._scan_unit(
                unit, remaining_limit, sql_context, table_alias, chunk_size
            )
            # Must run after the scan is drained; also drops the rejects table.
            quarantine = fetch_csv_rejects(self.db, unit, self._to_lazy)
        except Exception:
            drop_rejects(self.db, unit.rejects_table)
            raise
        return clean, quarantine, next_limit

    def _read(
        self,
        *,
        files: list[str],
        limit: int | None = None,
        sql_context: SQLContext | None = None,
        table_alias: str = "df",
        chunk_size: int = 50_000,
        return_quarantine: bool = False,
        **kwargs: Any,
    ) -> tuple[pl.LazyFrame, pl.LazyFrame]:
        """Stream `files` through DuckDB into (clean, quarantine) LazyFrames."""
        if not files:
            return pl.LazyFrame(), pl.LazyFrame()

        if kwargs:
            LOG.debug("Ignoring unused read options: %s", sorted(kwargs))

        units = plan_read_units(
            resolved_files=[self.fs.resolve(f) for f in files],
            ext_fn=get_file_ext,
            table_alias=table_alias,
            return_quarantine=return_quarantine,
        )

        clean_frames: list[pl.LazyFrame] = []
        quarantine_frames: list[pl.LazyFrame] = []
        remaining_limit = limit

        for unit in units:
            if remaining_limit is not None and remaining_limit <= 0:
                break

            unit_clean, unit_q, remaining_limit = self._read_unit(
                unit=unit,
                remaining_limit=remaining_limit,
                sql_context=sql_context,
                table_alias=table_alias,
                chunk_size=chunk_size,
            )
            clean_frames.append(unit_clean)
            quarantine_frames.append(unit_q)

        return concat_lazy_frames(clean_frames), concat_lazy_frames(quarantine_frames)

    @staticmethod
    def _split_archive(path: str) -> tuple[str, str | None]:
        """'a.zip!!x.csv' -> ('a.zip', 'x.csv'); plain path -> (path, None)."""
        base, sep, member = path.partition(_ARCHIVE_SEP)
        return (base, member) if sep else (path, None)

    def extract(
        self,
        source: str | list[str],
        file_pattern: str | None = None,
        sql_context: SQLContext | None = None,
        table_alias: str = "df",
        chunk_size: int = 50_000,
        temp_folder: str | Path | None = None,
        return_quarantine: bool = False,
        **kwargs: Any,
    ) -> tuple[pl.LazyFrame, pl.LazyFrame]:
        """Extract files and return (clean_lazyframe, quarantine_lazyframe).

        Inputs may freely mix:
        - plain paths:   's3://b/data.csv', '/tmp/x.parquet'
        - archive specs: 's3://b/a.zip!!inner/x.csv', 'b.tar.gz!!*.csv'
        Each distinct archive is opened once and kept alive until `_read()`
        finishes consuming the extracted members.
        """
        sources = [source] if isinstance(source, str) else source
        if not sources:
            raise FileNotFoundError(f"No files found at {source}")

        parsed = [
            self._split_archive(self.format_archive_path(f, file_pattern=file_pattern))
            for f in sources
        ]
        bases = list(dict.fromkeys(b for b, m in parsed if m is not None))
        multi = len(bases) > 1

        # With no archives, ExitStack is empty and this is the plain fast path.
        # _read() materializes eagerly, so wipe-on-exit of archive temp dirs is safe.
        with ExitStack() as stack:
            sessions = {
                base: stack.enter_context(
                    self.archive.open(
                        base, temp_dir=self._archive_temp_dir(base, temp_folder, multi)
                    )
                )
                for base in bases
            }
            ready = [
                self.fs.resolve(base) if member is None else sessions[base].extract_member(member)
                for base, member in parsed
            ]
            return self._read(
                files=ready,
                sql_context=sql_context,
                table_alias=table_alias,
                chunk_size=chunk_size,
                return_quarantine=return_quarantine,
                **kwargs,
            )

    @staticmethod
    def _archive_temp_dir(
        base: str,
        temp_folder: str | Path | None,
        multi: bool,
    ) -> str | Path | None:
        """Give each archive its own subdir when a shared temp_folder is supplied.

        Auto-managed temp dirs (temp_folder=None) are already unique per session,
        so no namespacing is needed there.
        """
        if temp_folder is None:
            return None
        if not multi:
            return temp_folder
        tag = hashlib.sha256(base.encode()).hexdigest()[:12]
        return Path(temp_folder) / tag

    # ------------------------------------------------------------------
    # Load
    # ------------------------------------------------------------------

    def load(
        self,
        df: pl.LazyFrame | pl.DataFrame,
        target_path: str,
        file_format: str = "parquet",
        **kwargs: Any,
    ) -> None:
        """Sink a DataFrame/LazyFrame to storage via its registered FormatHandler."""
        resolved = self.fs.resolve(target_path)
        fmt = file_format.lower()
        LOG.info("Writing DataFrame to %s (format=%s)", resolved, fmt)
        FormatHandler.create(fmt, self.fs.options).from_df(df, resolved, **kwargs)

    # ------------------------------------------------------------------
    # Archive path normalization
    # ------------------------------------------------------------------

    def format_archive_path(
        self,
        path: str,
        file_pattern: str | None = None,
    ) -> str:
        """Normalize an archive path into `<archive>!!<pattern>` virtual syntax.

        Non-archive paths are returned unchanged.

        Examples:
            - ('s3://bucket/data.zip', None)     -> 's3://bucket/data.zip!!*'
            - ('data.zip', 'folder/jan.csv')     -> 'data.zip!!folder/jan.csv'
            - ('data.tar.gz', '*.csv')           -> 'data.tar.gz!!*.csv'
            - ('local_file.csv', None)           -> 'local_file.csv'  (unchanged)
        """
        if not self.archive.is_supported(self.fs.resolve(path)):
            return path

        pattern = (file_pattern or "*").lstrip("/")
        clean = path.replace("zip://", "").replace("archive://", "")
        return f"{clean}{_ARCHIVE_SEP}{pattern}"

    def close(self) -> None:
        self.db.close()
