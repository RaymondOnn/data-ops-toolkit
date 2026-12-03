from enum import StrEnum
from typing import Any

import msgspec


class HookType(StrEnum):
    """Types of hooks to execute."""

    QUERY = "query"
    HTTP = "http"
    SCRIPT = "script"
    COPY = "copy"
    DELETE = "delete"
    ROUTINE = "routine"
    STORE = "store"
    LOOP = "loop"


class HookOnFailure(StrEnum):
    """Actions to take when a hook fails."""

    ABORT = "abort"
    WARN = "warn"
    SKIP = "skip"


class HookAction(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """A single hook action to execute.

    Fields are optional and validated at runtime based on `type`.
    Uses Python-safe names (e.g., `from_path` instead of `from`).
    """

    type: HookType

    # Shared
    id: str | None = None
    if_: str | None = msgspec.field(default=None, name="if")  # Maps YAML "if" to safe python attr
    connection: dict[str, Any] = {}  # For query and delete
    on_failure: HookOnFailure = HookOnFailure.ABORT
    timeout_seconds: int = 300

    # Query hook
    query: str | None = None  # SQL or file:// path

    # HTTP hook
    url: str | None = None
    method: str = "GET"  # GET | POST | PUT | DELETE
    headers: dict[str, str] | None = None
    body: str | dict[str, Any] | None = None
    write_to: str | None = None  # Local/storage target path for streaming downloads

    # Loop hook: run `steps` once per item; children read {{ loop.item }} and {{ loop.index }}
    items: list[Any] | str | None = None  # a list, or a "{{ expr }}" that returns one
    steps: list["HookAction"] = []  # actions run for each item

    # Script hook
    command: str | None = None

    # Copy hook
    from_path: str | None = None  # Source path/URI
    to_path: str | None = None  # Destination path/URI
    from_connection: dict[str, Any] = {}  # Source storage connection
    to_connection: dict[str, Any] = {}  # Destination storage connection
    single_file: bool = False  # Not read by the copy hook yet

    # Delete hook
    location: str | None = None  # Path to delete
    recursive: bool = False

    # Routine hook: run the actions of a YAML file; they read {{ params.<name> }}
    routine_path: str | None = None  # Path to routine YAML file
    params: dict[str, Any] = {}  # Values handed to the routine

    # Store hook
    key: str | None = None  # Run variable to set: {{ vars.<key> }}
    value: Any = None  # Any JSON value; a whole-string {{ expr }} keeps its type
    clear: bool = False  # Remove the variable instead of setting it

    @classmethod
    def from_dict(cls, config_dict: dict[str, Any]) -> "HookAction":
        """Decode a hook as written in YAML (config files and routine files alike)."""
        return msgspec.convert(config_dict, type=cls)


class ActivityHooks(msgspec.Struct, frozen=True):
    """Hooks of one step: `pre` runs before its activity, `post` after the activity succeeded."""

    pre: list[HookAction] = []
    post: list[HookAction] = []


# =============================================================================
# Outcome of one hook run
# =============================================================================


class HookStatus(StrEnum):
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class HookRecord(msgspec.Struct, frozen=True):
    """One hook's outcome, as `{{ hooks.<id> }}` and run_vars.json show it.

    One flat shape for every status, so an expression such as `hooks.x.error is None`
    never hits a missing key.
    """

    id: str
    status: HookStatus
    result: Any = None
    error: str | None = None
    error_type: str | None = None
    condition: str | None = None  # the `if:` that was false, for skipped hooks
    duration_secs: float | None = None

    @property
    def is_success(self) -> bool:
        return self.status is HookStatus.SUCCESS
