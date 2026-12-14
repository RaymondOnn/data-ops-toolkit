from enum import StrEnum
from typing import Any, Protocol, runtime_checkable

from metaclasses.registry import FunctionRegistry

from database.sql.exceptions import SQLCompilationFailed


class SQLOperationType(StrEnum):
    # core
    CREATE_TABLE = "create_table"
    CREATE_SCHEMA = "create_schema"
    TRUNCATE = "truncate"
    INSERT = "insert"
    UPDATE = "update"

    DROP_TABLE = "drop_table"
    DROP_VIEW = "drop_view"
    DROP_SCHEMA = "drop_schema"
    DESCRIBE_TABLE = "describe_table"
    LIKE_TABLE = "like_table"
    CLONE_TABLE = "clone_table"

    ADD_COLUMN = "add_column"

    # merge
    UPSERT = "upsert"
    MERGE_INSERT = "merge_insert"
    MERGE_DELETE = "merge_delete"
    MERGE_UPSERT = "merge_upsert"
    MERGE_UPDATE = "merge_update"

    # metadata
    EXIST = "table_exists"
    COLUMNS = "columns"

    # analysis
    SELECT = "select"
    COUNT = "count"
    MINUS = "minus"


class SQLOperation(
    FunctionRegistry,
    registry_name="SQLOperationRegistry",
    auto_key=False,
    package_paths="database.sql.operations",
):
    @classmethod
    def compile(
        cls,
        operation_type: SQLOperationType | str,
        compiler: "CompilesSQL",
        *args: Any,
        **kwargs: Any,
    ) -> str:
        """Compiles a SQL query by invoking the registered function for the given operation.

        Args:
            operation_type: Target operation key or enum value.
            compiler: CompilesSQL instance containing dialect and configuration.
            *args: Positional arguments for the compilation function.
            **kwargs: Keyword arguments for the compilation function.

        Returns:
            The compiled SQL string.

        Raises:
            SQLCompilationFailed: If operation_type is not registered or template is missing.
        """
        key = str(operation_type)
        try:
            return cls.invoke(key, compiler, *args, **kwargs)
        except KeyError as e:
            raise SQLCompilationFailed(
                f"Unsupported SQL operation: '{key}' for dialect '{compiler.dialect}'."
            ) from e


@runtime_checkable
class CompilesSQL(Protocol):
    """Structural interface of SQLCompiler used by operation handlers."""

    dialect: str
    dialect_enum: Any
    template: Any

    def quote_identifier(self, identifier: str) -> str: ...
    def compile_conditions(self, conditions: Any, clause: str = "") -> str: ...
    def compile_expr(self, func_name: str, **kwargs: Any) -> str: ...
    def _build_list_clause(self, keyword: str, items: list[str] | None) -> str: ...
    def _build_joins(self, joins: Any) -> str: ...
    def _format_operand(self, val: Any) -> str: ...
    def validate_identifier(self, identifier: str) -> dict[str, Any] | None: ...
    def _map_generic_type(self, raw_type: str) -> str: ...
