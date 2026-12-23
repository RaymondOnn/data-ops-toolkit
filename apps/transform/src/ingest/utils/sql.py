import posixpath
import re
from importlib.resources import files
from pathlib import PurePosixPath

from pyspark.sql import SparkSession

INCLUDE_PATTERN = re.compile(
    r"^\s*--\s*@include\s+(.+?)\s*$",
    re.MULTILINE,
)


def _validate_table_name(table_name: str) -> tuple[str, str, str]:
    """Validate a Unity Catalog three-part table name."""
    parts = table_name.split(".")

    if len(parts) != 3:
        raise ValueError("Checkpoint table must use catalog.schema.table format.")

    pattern = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

    if not all(pattern.fullmatch(part) for part in parts):
        raise ValueError(f"Invalid table name: {table_name}")

    return tuple(f"`{part}`" for part in parts)


def sql_string(value: str) -> str:
    """Escape a Python string for use as a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def load_sql(
    filename: str,
    package: str = "ingest.sql",
    _stack: tuple[str, ...] = (),
) -> list[str]:
    """
    Load a SQL file and recursively load its included files.

    Includes are resolved relative to the importing file.
    Each file must contain at most one SQL statement.
    """

    filename = posixpath.normpath(filename)

    if filename.startswith("../") or filename in (".", ".."):
        raise ValueError(f"Invalid SQL file path: {filename}")

    if filename in _stack:
        raise ValueError(f"Circular SQL include detected: {' -> '.join((*_stack, filename))}")

    resource = files(package).joinpath(*PurePosixPath(filename).parts)

    if not resource.is_file():
        raise FileNotFoundError(f"SQL file not found: {filename}")

    sql = resource.read_text(encoding="utf-8")

    statements = []

    # Load included files first.
    for match in INCLUDE_PATTERN.finditer(sql):
        include_path = posixpath.normpath(
            posixpath.join(
                posixpath.dirname(filename),
                match.group(1),
            )
        )

        if include_path.startswith("../") or include_path == "..":
            raise ValueError(f"SQL include escapes package directory: {match.group(1)}")

        statements.extend(
            load_sql(
                filename=include_path,
                package=package,
                _stack=(*_stack, filename),
            )
        )

    # Remove include directives from the current file.
    sql = INCLUDE_PATTERN.sub("", sql).strip()

    if sql:
        statements.append(sql)

    return statements


def execute_sql_file(
    spark: SparkSession,
    filename: str,
    package: str = "ingest.sql",
) -> None:
    """Load and execute a SQL file and its dependencies."""

    statements = load_sql(
        filename=filename,
        package=package,
    )

    for statement in statements:
        spark.sql(statement)
