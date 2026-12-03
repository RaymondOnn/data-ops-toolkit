import contextlib
import logging
import re
from collections.abc import Generator
from pathlib import Path
from typing import Any

import pyarrow as pa
from duckdb import DuckDBPyConnection

from .base import DBClient

LOG = logging.getLogger(__name__)

_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_EXT_RE = re.compile(r"[a-z][a-z0-9_]*")
_MEMORY_RE = re.compile(r"\d+(?:\.\d+)?\s*(?:B|KB|MB|GB|TB)", re.I)


def _validate_identifier(name: str, *, what: str = "identifier") -> str:
    if not _IDENT_RE.fullmatch(name):
        raise ValueError(f"Invalid {what}: {name!r}")
    return name


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _iter_reader(
    reader: pa.RecordBatchReader,
    _hold: Any = None,
) -> Generator[pa.RecordBatch, None, None]:
    """Stream Arrow batches, closing the reader on exit.

    `_hold` is unused — it only exists to keep the originating DuckDB
    cursor alive for the reader's lifetime (DuckDB's Arrow reader can
    reference cursor-owned buffers).
    """
    try:
        yield from reader
    finally:
        reader.close()


@DBClient.register(key="duckdb")
class DuckDBClient(DBClient):
    """Embedded DuckDB client.

    Uses a single in-process connection (`self.conn`) for commands and as
    the parent for per-query cursors. The DBClient pooling layer is
    intentionally bypassed — DuckDB is embedded, so pooling connections
    provides no benefit and risks accidentally opening a second database
    handle (which for `:memory:` means an empty one).
    """

    db_type: str = "duckdb"

    def __init__(self, **config):
        super().__init__(**config)
        self.conn = self.connect()
        self._ensure_extension("httpfs")
        self._apply_tuning()

    # ------------------------------------------------------------------
    # Pool opt-out
    # ------------------------------------------------------------------

    def _init_pool(self) -> None:
        raise NotImplementedError(
            "DuckDBClient is embedded and uses a single direct connection; "
            "use .command()/.query()/.conn, not the pool."
        )

    # ------------------------------------------------------------------
    # Tuning
    # ------------------------------------------------------------------

    def _apply_tuning(self) -> None:
        """Apply DuckDB session tuning from `config`, with validation."""
        threads = int(self.config.get("threads", 4))
        if threads <= 0:
            raise ValueError(f"threads must be positive, got {threads}")
        self.command(f"SET threads = {threads};")

        max_memory = str(self.config.get("max_memory", "8GB"))
        if not _MEMORY_RE.fullmatch(max_memory):
            raise ValueError(f"Invalid max_memory: {max_memory!r}")
        self.command(f"SET max_memory = {_quote(max_memory)};")

        # Both defaults favour bulk ingestion throughput. Override per call:
        #   preserve_insertion_order=True  → deterministic ordering (slower)
        #   enable_object_cache=False      → no stale file-listing cache
        if not self.config.get("preserve_insertion_order", False):
            self.command("SET preserve_insertion_order = false;")
        if self.config.get("enable_object_cache", True):
            self.command("SET enable_object_cache = true;")

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def connect(self) -> DuckDBPyConnection:
        import duckdb
        from clients.base import ClientCantConnect

        try:
            conn = duckdb.connect(
                database=self.config.get("database", ":memory:"),
                read_only=False,
            )
            self._ping(conn)
            return conn
        except Exception as e:
            raise ClientCantConnect("Failed to connect to DuckDB") from e

    def _ping(self, conn: DuckDBPyConnection) -> None:
        conn.execute("SELECT 1")

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    def command(self, sql: str, params: Any = None) -> None:
        with self._lock:
            if params is None:
                self.conn.execute(sql)
            else:
                self.conn.execute(sql, params)

    def query(
        self,
        sql: str,
        params: Any = None,
        chunk_size: int | None = None,
    ) -> Generator[pa.RecordBatch, None, None]:
        """Execute SQL, stream results as Arrow RecordBatches.

        Uses con.sql() to create a relation (the 2.0 way). Parameters are
        bound via a separate execute() on a cursor, then the query is
        re-run through con.sql() — or, if no params, directly.

        For parameterized queries, we bind params on a cursor and then
        read the cursor's result set row-by-row into Arrow. This is the
        only way to get parameter binding with the relational API in 2.0.
        """
        batch_size = chunk_size if chunk_size is not None else 131072

        if params is None:
            with self._lock:
                rel = self.conn.sql(sql)
            reader = rel.to_arrow_reader(batch_size=batch_size)
            return _iter_reader(reader, _hold=rel)

        with self._lock:
            cursor = self.conn.cursor()
            cursor.execute(sql, params)
        reader = cursor.to_arrow_reader(batch_size=batch_size)
        return _iter_reader(reader, _hold=cursor)

    # ------------------------------------------------------------------
    # Configuration
    # ------------------------------------------------------------------

    def configure_temp_dir(
        self,
        temp_dir: str | Path,
        max_size: str | None = None,
    ) -> None:
        """Configure out-of-core temp directory and optional size cap."""
        path = Path(temp_dir)
        path.mkdir(parents=True, exist_ok=True)
        self.command(f"SET temp_directory = {_quote(str(path))};")

        if max_size is not None:
            size_str = str(max_size)
            if not _MEMORY_RE.fullmatch(size_str):
                raise ValueError(f"Invalid max_size: {size_str!r}")
            self.command(f"SET max_temp_directory_size = {_quote(size_str)};")

    def _ensure_extension(self, ext_name: str, repository: str | None = None) -> None:
        ext = ext_name.lower()
        if not _EXT_RE.fullmatch(ext):
            raise ValueError(f"Invalid extension name: {ext_name!r}")
        if repository is not None and not _EXT_RE.fullmatch(repository.lower()):
            raise ValueError(f"Invalid extension repository: {repository!r}")

        with self._lock:
            row = self.conn.execute(
                "SELECT installed, loaded FROM duckdb_extensions() WHERE lower(extension_name) = ?",
                (ext,),
            ).fetchone()
        is_installed, is_loaded = (row[0], row[1]) if row else (False, False)

        if not is_installed:
            LOG.debug("Extension %r not installed; installing...", ext)
            repo_clause = f" FROM {repository}" if repository else ""
            self.command(f"INSTALL {ext}{repo_clause};")

        if not is_loaded:
            LOG.debug("Loading extension %r...", ext)
            self.command(f"LOAD {ext};")

    # ------------------------------------------------------------------
    # Source expression resolution
    # ------------------------------------------------------------------

    def resolve_source_expr(
        self,
        file_paths: str | Path | list[str] | list[Path],
        ext: str | None = None,
        rejects_table: str | None = None,
    ) -> str:
        """Resolve file path(s) into a DuckDB reader expression."""
        paths = (
            [str(file_paths)]
            if isinstance(file_paths, str | Path)
            else [str(p) for p in file_paths]
        )

        if not ext and paths:
            ext = Path(paths[0]).suffix.lstrip(".").lower()
        ext = (ext or "parquet").lower()

        if rejects_table is not None:
            _validate_identifier(rejects_table, what="rejects_table")

        quoted = [_quote(p) for p in paths]
        file_list = "[" + ", ".join(quoted) + "]"

        source_expr = ""
        match ext:
            case "csv":
                if rejects_table:
                    source_expr = f"""read_csv(
                            {file_list},
                            union_by_name=False,
                            ignore_errors=True,
                            store_rejects=True,
                            rejects_table={_quote(rejects_table)})"""
                else:
                    source_expr = f"""read_csv(
                            {file_list},
                            union_by_name=True,
                            ignore_errors=True)"""

            case "json" | "jsonl":
                source_expr = f"read_json_auto({file_list}, ignore_errors=True)"

            case "parquet":
                source_expr = f"read_parquet({file_list})"

            case "xml":
                try:
                    self._ensure_extension("webbed", "community")
                except Exception as e:
                    raise RuntimeError(
                        "XML reading requires the 'webbed' community extension. "
                        "Install it manually or convert to CSV/JSON first."
                    ) from e
                source_expr = f"read_xml({file_list}, ignore_errors=True)"

            case "delta":
                self._ensure_extension("delta")
                if len(paths) > 1:
                    LOG.warning(
                        "delta_scan takes a single table root; ignoring %d extra path(s).",
                        len(paths) - 1,
                    )
                source_expr = f"delta_scan({quoted[0]})"

            case "iceberg":
                self._ensure_extension("iceberg")
                if len(paths) > 1:
                    LOG.warning(
                        "iceberg_scan takes a single table root; ignoring %d extra path(s).",
                        len(paths) - 1,
                    )
                source_expr = f"iceberg_scan({quoted[0]})"

            case _:
                if len(paths) > 1:
                    raise ValueError(
                        f"No reader for extension {ext!r}; cannot combine "
                        f"{len(paths)} files in one expression."
                    )
                LOG.info("Unknown extension %r; selecting directly from file.", ext)
                source_expr = quoted[0]
        return source_expr

    # ------------------------------------------------------------------
    # View registration
    # ------------------------------------------------------------------

    def register_view(
        self,
        view_name: str,
        source: str,
        is_expression: bool = True,
    ) -> None:
        """Register a SQL expression, query, or raw path as a named view."""
        _validate_identifier(view_name, what="view name")
        src = source if is_expression else _quote(source)
        self.command(f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM {src}")
        LOG.debug("Registered view %r -> %s", view_name, src)

    def register_source_view(
        self,
        view_name: str,
        paths: str | Path | list[str] | list[Path],
        ext: str | None = None,
    ) -> None:
        """Register a view over files, directories, or globs.

        Local directories auto-glob as `<dir>/*.<ext>` (ext defaults to
        `parquet`). Remote paths must be explicit — this method cannot
        distinguish a remote directory from a remote file without a network
        round-trip, so pass a glob or file list.
        """
        if isinstance(paths, Path):
            paths = str(paths)

        if isinstance(paths, str) and "://" not in paths and Path(paths).is_dir():
            file_ext = (ext or "parquet").lower()
            paths = str(Path(paths) / f"*.{file_ext}")
            ext = ext or file_ext

        source_expr = self.resolve_source_expr(file_paths=paths, ext=ext)
        self.register_view(view_name, source_expr, is_expression=True)

    # ------------------------------------------------------------------
    # Export / ingest
    # ------------------------------------------------------------------

    def copy_to_parquet(
        self,
        query: str,
        output_path: str | Path,
        per_thread: bool = True,
        **copy_options: Any,
    ) -> None:
        """Export `query` results to Parquet file(s).

        With `per_thread=True` (default), `output_path` is a directory and
        DuckDB writes one file per thread. With `per_thread=False`, it is
        the target file.

        `copy_options` are inserted verbatim (e.g. `COMPRESSION='zstd'`);
        the caller is trusted, same as with `query`.
        """
        out = Path(output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        if per_thread:
            out.mkdir(parents=True, exist_ok=True)

        opts = ["FORMAT PARQUET", f"PER_THREAD_OUTPUT {str(per_thread).upper()}"]
        for key, value in copy_options.items():
            opts.append(f"{key.upper()} {value}")

        self.command(f"COPY ({query}) TO {_quote(str(out))} ({', '.join(opts)})")

    def copy(
        self,
        table: str,
        filepaths: str | list[str],
        file_format: str,
        **kwargs: Any,
    ) -> None:
        """Bulk-ingest files into `table` via `INSERT ... SELECT`.

        Complements `DatabaseConnector.copy_from_file`, which normalizes a
        directory / list into a concrete file list and calls this method.

        Optional kwargs:
            columns: list[str] | str
                If provided, projects and inserts only these columns.
                Both the INSERT target list and the SELECT projection use
                the same names, so column ordering in the file doesn't matter.
        """
        _validate_identifier(table, what="table name")

        filepaths = [filepaths] if isinstance(filepaths, str) else filepaths
        if not filepaths:
            LOG.warning("copy(): no files supplied for table %r", table)
            return

        source = self.resolve_source_expr(filepaths, ext=file_format)

        columns = kwargs.get("columns") or []
        if isinstance(columns, str):
            columns = [columns]
        for col in columns:
            _validate_identifier(col, what="column name")

        if columns:
            col_list = ", ".join(columns)
            self.command(f"INSERT INTO {table} ({col_list}) SELECT {col_list} FROM {source}")
        else:
            self.command(f"INSERT INTO {table} SELECT * FROM {source}")

        LOG.info(
            "Ingested %d file(s) into %r via %s",
            len(filepaths),
            table,
            file_format,
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def close(self) -> None:
        super().close()
        conn = getattr(self, "conn", None)
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()
