from enum import StrEnum
from typing import Final

import polars as pl


class TypeGroup(StrEnum):
    """Canonical type groups for cross-database compatibility."""

    NUMERIC = "NUMERIC"
    TEXT = "TEXT"
    TEMPORAL = "TEMPORAL"
    BOOLEAN = "BOOLEAN"
    BINARY = "BINARY"
    OBJECT = "OBJECT"
    NULL = "NULL"


# Type Registry: Database -> Native Type -> TypeGroup
_GLOBAL_TYPE_MAPPING: Final[dict[str, TypeGroup]] = {
    # Text types (Consolidating all database variations to TEXT)
    "varchar": TypeGroup.TEXT,
    "varchar2": TypeGroup.TEXT,
    "nvarchar2": TypeGroup.TEXT,
    "text": TypeGroup.TEXT,
    "string": TypeGroup.TEXT,
    "fixedstring": TypeGroup.TEXT,
    "clob": TypeGroup.TEXT,
    "uuid": TypeGroup.TEXT,
    "_text": TypeGroup.TEXT,
    # Numeric types
    "int4": TypeGroup.NUMERIC,
    "int8": TypeGroup.NUMERIC,
    "int32": TypeGroup.NUMERIC,
    "int64": TypeGroup.NUMERIC,
    "float64": TypeGroup.NUMERIC,
    "number": TypeGroup.NUMERIC,
    "binary_double": TypeGroup.NUMERIC,
    "_int4": TypeGroup.NUMERIC,
    # Boolean types
    "bool": TypeGroup.BOOLEAN,
    "boolean": TypeGroup.BOOLEAN,
    # Temporal types
    "date": TypeGroup.TEMPORAL,
    "datetime": TypeGroup.TEMPORAL,
    "timestamp": TypeGroup.TEMPORAL,
    "timestamptz": TypeGroup.TEMPORAL,
    # Object / Semi-structured types
    "jsonb": TypeGroup.OBJECT,
    "json": TypeGroup.OBJECT,
    # Binary types
    "bytea": TypeGroup.BINARY,
    "raw": TypeGroup.BINARY,
}

GENERIC_TO_TYPE_GROUP: Final[dict[str, TypeGroup]] = {
    "string": TypeGroup.TEXT,
    "integer": TypeGroup.NUMERIC,
    "decimal": TypeGroup.NUMERIC,
    "float": TypeGroup.NUMERIC,
    "boolean": TypeGroup.BOOLEAN,
    "date": TypeGroup.TEMPORAL,
    "time": TypeGroup.TEMPORAL,
    "datetime": TypeGroup.TEMPORAL,
    "json": TypeGroup.OBJECT,
    "binary": TypeGroup.BINARY,
}

# Polars type mapping
_POLARS_MAP: Final = {
    TypeGroup.NUMERIC: pl.Float64,
    TypeGroup.TEXT: pl.Utf8,
    TypeGroup.TEMPORAL: pl.Datetime,
    TypeGroup.BOOLEAN: pl.Boolean,
    TypeGroup.BINARY: pl.Binary,
    TypeGroup.OBJECT: pl.Utf8,  # JSON stored as string in Parquet
    TypeGroup.NULL: pl.Null,
}

POLARS_TO_GENERIC: Final[dict[type[pl.DataType] | pl.DataType, str]] = {
    # Text
    pl.Utf8: "string",
    pl.String: "string",
    pl.Categorical: "string",
    # Integer / Numeric
    pl.Int8: "integer",
    pl.Int16: "integer",
    pl.Int32: "integer",
    pl.Int64: "integer",
    pl.UInt8: "integer",
    pl.UInt16: "integer",
    pl.UInt32: "integer",
    pl.UInt64: "integer",
    # Float / Decimal
    pl.Float32: "float",
    pl.Float64: "float",
    pl.Decimal: "decimal",
    # Boolean
    pl.Boolean: "boolean",
    # Temporal
    pl.Date: "date",
    pl.Time: "time",
    pl.Datetime: "datetime",
    pl.Duration: "datetime",
    # Complex / Semi-structured
    pl.Struct: "json",
    pl.List: "json",
    pl.Array: "json",
    pl.Object: "json",
    # Binary
    pl.Binary: "binary",
}

DEFAULT_TYPE_GROUP: Final = TypeGroup.TEXT
DEFAULT_POLARS_TYPE: Final = pl.Utf8
