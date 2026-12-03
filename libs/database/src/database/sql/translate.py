from typing import Any

import polars as pl

from database.dtypes import (
    _POLARS_MAP,
    DEFAULT_POLARS_TYPE,
    GENERIC_TO_TYPE_GROUP,
    POLARS_TO_GENERIC,
    TypeGroup,
)

from .types import Dialect, DialectTemplate


class TypeTranslater:
    """Resolves database-specific types to canonical Polars types."""

    @classmethod
    def db_to_generic(cls, dialect: "str | Dialect", raw_type: str) -> str:
        """Looks up the dialect's native_type_map from the YAML template."""
        dialect_enum = Dialect(dialect.casefold())
        template = DialectTemplate.build(dialect_enum)

        cleaned_type = cls._normalize_type(raw_type)

        # 1. Check template native_type_map (e.g. "character varying" -> "string")
        generic_type = template.native_type_map.get(cleaned_type)
        if generic_type:
            return generic_type

        # 2. Fallback prefix check (e.g. "varchar(255)" -> "varchar")
        base_type = cleaned_type.split("(")[0].strip()
        return template.native_type_map.get(base_type, "string")

    @classmethod
    def polars_to_generic(cls, dtype: pl.DataType | type[pl.DataType]) -> str:
        """Converts a Polars DataType instance or class to a generic pipeline type string."""
        # Handle instance vs class (e.g. pl.Datetime vs pl.Datetime('us'))
        dtype_key = type(dtype) if not isinstance(dtype, type) else dtype
        return POLARS_TO_GENERIC.get(dtype_key, "string")

    @classmethod
    def generic_to_db(cls, dialect: "str | Dialect", generic_type: str) -> str:
        """Maps a generic type string to the database's native type using dialect templates."""
        dialect_enum = Dialect(dialect.casefold())
        template = DialectTemplate.build(dialect_enum)

        cleaned_generic = generic_type.strip().lower()
        native_type = template.general_type_map.get(cleaned_generic)

        if not native_type:
            # Fallback if mapping not found in general_type_map
            return "String" if dialect_enum == Dialect.CLICKHOUSE else "VARCHAR"

        return native_type

    @classmethod
    def polars_to_db(cls, dialect: "str | Dialect", dtype: pl.DataType | type[pl.DataType]) -> str:
        """Polars DataType -> Generic Type -> Database Native Type."""
        generic_type = cls.polars_to_generic(dtype)
        return cls.generic_to_db(dialect, generic_type)

    @classmethod
    def db_to_group(cls, dialect: str | Dialect, raw_type: str) -> TypeGroup:
        """DB type -> Generic Type -> TypeGroup"""
        generic_type = cls.db_to_generic(dialect, raw_type)
        return GENERIC_TO_TYPE_GROUP.get(generic_type, TypeGroup.TEXT)

    @classmethod
    def db_to_polars(cls, dialect: str | Dialect, raw_type: str) -> pl.DataType:
        """DB type -> Generic Type -> TypeGroup -> Polars DataType"""
        group = cls.db_to_group(dialect, raw_type)
        return _POLARS_MAP.get(group, pl.Utf8)

    @classmethod
    def group_to_polars(cls, group: TypeGroup) -> Any:
        """Map TypeGroup to canonical Polars data type."""
        return _POLARS_MAP.get(group, DEFAULT_POLARS_TYPE)

    @classmethod
    def _normalize_type(cls, raw_type: str) -> str:
        if not raw_type:
            return ""

        raw = raw_type.strip().lower()

        # Unpack ClickHouse Nullable(...) or LowCardinality(...)
        while raw.startswith(("nullable(", "lowcardinality(")):
            raw = raw[raw.find("(") + 1 : -1].strip()

        # Strip standard parameter lengths like varchar(255) if exact match fails
        return raw

    # Convenience methods
    @classmethod
    def is_numeric(cls, db_type: str, raw_type: str) -> bool:
        """Check if a type belongs to the NUMERIC group."""
        return cls.db_to_group(db_type, raw_type) == TypeGroup.NUMERIC

    @classmethod
    def is_text(cls, db_type: str, raw_type: str) -> bool:
        """Check if a type belongs to the TEXT group."""
        return cls.db_to_group(db_type, raw_type) == TypeGroup.TEXT
