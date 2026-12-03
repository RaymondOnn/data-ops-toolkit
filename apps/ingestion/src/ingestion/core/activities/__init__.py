from collections.abc import Callable
from typing import Any

from ingestion.core.activities.extract.config import parse_extract_config
from ingestion.core.activities.publish.config import parse_publish_config
from ingestion.core.activities.transform.config import parse_transform_config
from ingestion.core.activities.write.config import parse_write_config

from .contracts import ErrorInfo
from .types import ActivityConfig, ActivityPayload, ActivityType

# Define a strict unified type signature for activity parsers
ActivityParserFn = Callable[[dict[str, Any], dict[str, Any]], ActivityConfig]

ACTIVITY_PARSERS: dict[str, ActivityParserFn] = {
    "extract": parse_extract_config,
    "transform": parse_transform_config,
    "write": parse_write_config,
    "publish": parse_publish_config,
}


def parse_activity_config(
    activity_type: ActivityType, step: dict[str, Any], context: dict[str, Any]
) -> ActivityConfig | None:
    parser = ACTIVITY_PARSERS.get(activity_type.casefold())
    return parser(step, context) if parser else None


__all__ = [
    "ActivityConfig",
    "ActivityPayload",
    "ErrorInfo",
    "parse_activity_config",
]
