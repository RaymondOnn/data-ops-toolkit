"""Serialise/deserialise cursor values for persistence."""

import json
from typing import Any

from .types import CheckpointType


def encode_value(v: Any) -> str | None:
    """JSON-encode a cursor value. Use ``or ""`` for str-typed DB fields."""
    return None if v is None else json.dumps(v)


def decode_value(raw: str | None, ctype: CheckpointType) -> Any:
    """Inverse of :func:`encode_value`. Tolerant of legacy plain-string rows."""
    if raw is None or raw == "":
        return None
    try:
        v = json.loads(raw)
    except (TypeError, ValueError):
        v = raw
    if v is None:
        return None
    if ctype is CheckpointType.MONOTONIC_ID:
        return int(v)
    return v


def decode_metadata(raw: str | None) -> dict[str, Any] | None:
    if not raw:
        return None
    try:
        parsed = json.loads(raw) if isinstance(raw, str) else raw
        return parsed if isinstance(parsed, dict) else None
    except (TypeError, ValueError):
        return None
