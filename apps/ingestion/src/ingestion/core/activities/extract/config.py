from typing import Any

import msgspec
from database.sql import SQLContext
from msgspec import field

from ingestion.core.activities.contracts.config import BaseActivityConfig, StepParams


class ExtractConfig(BaseActivityConfig, tag="extract"):
    """Configuration for data extraction."""

    resource: str  # Table name, path, or endpoint
    num_workers: int = 10
    # load_mode: Literal["append", "delta"] = "append"
    connection: dict[str, Any] = field(default_factory=dict)

    sql_context: SQLContext = field(default_factory=SQLContext)
    columns: dict[str, str] = field(default_factory=dict)
    null_if: list[str] = field(default_factory=list)
    batch_size: int | None = None
    flatten: int = -1

    # ---- file only attributes ----
    # compression: str | None = None
    glob: str | None = None
    # header: bool = True
    # skip_blank_lines: bool = True

    mode: str | None = None
    primary_keys: str | list[str] = field(default_factory=list)
    update_key: str | None = None
    backfill: str | None = None

    @property
    def select(self) -> list[str]:
        return (self.sql_context.main.select if self.sql_context.main else None) or []

    @property
    def where(self) -> Any | None:
        return self.sql_context.main.where if self.sql_context.main else None

    @property
    def limit(self) -> int | None:
        return self.sql_context.main.limit if self.sql_context.main else None

    @property
    def sql(self) -> str | None:
        if self.sql_context.sql:
            return self.sql_context.sql
        return self.sql_context.main.sql if self.sql_context.main else None


WITH_KEYS = frozenset(
    {
        "object",
        "select",
        "where",
        "limit",
        "sql",
        "glob",
        "num_workers",
        "columns",
        "null_if",
        "flatten",
        "hooks",
    }
)


def parse_extract_config(step: dict[str, Any], context: dict[str, Any]) -> ExtractConfig:
    """Parse extract step parameters into ExtractConfig."""

    step_params = StepParams(step.get("with"))

    # 1. Resolve object (check step_with -> step_params -> context)
    resource_obj = step_params["object"]
    if not resource_obj:
        raise KeyError(f"Missing required extraction field 'object' in step config: {step_params}")

    resource_str = str(resource_obj)

    # 2. Resolve connection (check step_with -> step_params -> source dict -> context)
    source_cfg = context.get("source", {})
    source_conn = source_cfg.get("connection") if isinstance(source_cfg, dict) else None

    if not (connection := source_conn):
        raise ValueError(
            f"Missing required 'connection' for extract step '{step_params.get('id', resource_str)}'."
        )

    # 3. Build SQL Context
    sql_ctx = {
        "from": resource_str,
        "select": step_params.get("select"),
        "where": step_params.get("where"),
        "limit": step_params.get("limit"),
        "sql": step_params.get("sql"),
    }

    # 4. Construct payload
    raw_payload = {
        "resource": resource_str,
        "connection": connection,
        "glob": step_params.get("glob"),
        "num_workers": step_params.get("num_workers"),
        "sql_context": {"main": sql_ctx},
        "columns": step_params.get("columns"),
        "null_if": step_params.get("null_if"),
        "flatten": step_params.get("flatten"),
        "mode": context["mode"],
        "primary_keys": context.get("primary_keys", []),
        "update_key": context.get("update_key"),
    }

    payload = {k: v for k, v in raw_payload.items() if v is not None}
    return msgspec.convert(payload, type=ExtractConfig)
