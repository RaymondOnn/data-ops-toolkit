from msgspec import Struct, field
from utils.dates import current_timestamp

from ingestion.extras.quarantine.types import QuarantineResult


class BasePayload(Struct, kw_only=True, tag_field="activity"):
    """Base payload with timestamps."""

    step_id: str
    # activity: ActivityType
    start_time: str = field(
        default_factory=lambda: current_timestamp(naive=True).isoformat(sep=" ")
    )
    end_time: str = field(default_factory=lambda: current_timestamp(naive=True).isoformat(sep=" "))
    quarantine: QuarantineResult | None = None


class ErrorInfo(Struct, kw_only=True):
    """Error information for failed stages."""

    step_id: str
    activity_type: str
    error_type: str
    message: str
    traceback: str | None = None
    timestamp: str = field(default_factory=lambda: current_timestamp(naive=True).isoformat(sep=" "))
