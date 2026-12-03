from msgspec import Struct

from ingestion.core.activities.types import ActivityConfig, ActivityType
from ingestion.extras.hooks.types import ActivityHooks


class StepContext(Struct, kw_only=True):
    """Configuration for a single pipeline step as declared in job.yaml.

    A step binds a logical id (e.g., 'normalize') to a pipeline activity
    (e.g., 'transform') and carries activity-specific config and hooks.
    Multiple steps can share the same activity (e.g., two extract steps).
    """

    id: str  # logical name, used as workspace folder name and template key
    activity_type: ActivityType  # maps to ActivityType enum value (extract, transform, write, ...)

    # Activity-specific configs — at most one will be set per step
    config: ActivityConfig | None = None

    # Per-step hooks
    hooks: ActivityHooks | None = None
