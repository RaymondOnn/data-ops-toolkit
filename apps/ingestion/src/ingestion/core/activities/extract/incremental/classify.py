"""Config -> taxonomy: which checkpoint type and filter scope a activity uses.

``scope_for`` picks where a WHERE clause applies;
``checkpoint_type_for`` picks the cursor type from an ordered rule
list (first match wins).
"""

from collections.abc import Callable
from typing import Any

from ingestion.core.activities.extract.incremental.predicate import FilterScope
from ingestion.extras.checkpoints.checkpoint import CheckpointType
from msgspec import Struct

_FILES_CONNECTIONS = {"s3", "gcs", "local", "hdfs", "file", "azure", "adls"}
_API_CONNECTIONS = {"api", "http", "rest", "stripe", "hubspot", "salesforce"}
_STREAM_CONNECTIONS = {"kafka", "kinesis", "pubsub", "eventhub"}


# ── config → taxonomy ────────────────────────────────────────────────────
def scope_for(connection_type: str | None) -> FilterScope:
    """Pick the WHERE-clause scope for a connection type."""
    ct = (connection_type or "").lower()
    if ct in _FILES_CONNECTIONS:
        return FilterScope.FILES_META
    if ct in _API_CONNECTIONS or ct in _STREAM_CONNECTIONS:
        return FilterScope.NONE
    return FilterScope.SQL_TABLE


class _TypeInputs(Struct):
    is_cdc: bool
    is_refresh: bool  # SNAPSHOT / FULL_REFRESH
    connection: str  # lower-cased
    key: str  # lower-cased update_key


_TypeRule = Callable[[_TypeInputs], CheckpointType | None]

_TS_KEY_TOKENS = ("time", "modified", "updated")  # "mtime" is covered by "time"


def _rule_timestamp_key(i: _TypeInputs) -> CheckpointType | None:
    if any(tok in i.key for tok in _TS_KEY_TOKENS):
        return CheckpointType.MONOTONIC_TIMESTAMP
    return None


def _rule_date_key(i: _TypeInputs) -> CheckpointType | None:
    if i.key == "partition_date" or i.key.endswith("_date"):
        return CheckpointType.PARTITION_DATE
    return None


def _rule_api(i: _TypeInputs) -> CheckpointType | None:
    if i.connection in _API_CONNECTIONS:
        return CheckpointType.CURSOR if "cursor" in i.key else CheckpointType.PAGE
    return None


def _rule_stream(i: _TypeInputs) -> CheckpointType | None:
    return CheckpointType.OFFSET if i.connection in _STREAM_CONNECTIONS else None


def _rule_refresh(i: _TypeInputs) -> CheckpointType | None:
    return CheckpointType.PARTITION_DATE if i.is_refresh else None


def _rule_cdc(i: _TypeInputs) -> CheckpointType | None:
    return CheckpointType.LSN if i.is_cdc else None  # streams matched earlier


# First match wins. Order is the precedence: it reproduces the previous
# last-assignment-wins chain, so persisted checkpoint types stay stable
# (changing a dataset's type raises CheckpointTypeMismatch on resume).
_TYPE_RULES: tuple[_TypeRule, ...] = (
    _rule_timestamp_key,
    _rule_date_key,
    _rule_api,
    _rule_stream,
    _rule_refresh,
    _rule_cdc,
)


def checkpoint_type_for(
    mode: str | Any,
    connection_type: str | None,
    update_key: str | None,
) -> CheckpointType:
    """Map (load mode, connection, update_key) -> CheckpointType.

    Evaluates ``_TYPE_RULES`` in order; falls back to ``MONOTONIC_ID``.
    """
    from ingestion.core.activities.models import WriteMode

    m = str(mode).lower() if mode else ""
    inputs = _TypeInputs(
        is_cdc=m == WriteMode.CDC.value,
        is_refresh=m in (WriteMode.SNAPSHOT.value, WriteMode.FULL_REFRESH.value),
        connection=(connection_type or "").lower(),
        key=(update_key or "").lower(),
    )
    for rule in _TYPE_RULES:
        if (result := rule(inputs)) is not None:
            return result
    return CheckpointType.MONOTONIC_ID
