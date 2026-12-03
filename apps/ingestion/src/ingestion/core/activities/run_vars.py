"""Run variables: values that outlive a single hook or step (cf. Databricks task values).

File: <task workspace>/run_vars.json

    {
      "vars":  {"batch_id": "abc"},
      "hooks": {"<step_id>": {"<hook_id>": {"status": "success", "result": {}, "is_success": true}}}
    }

Templates read them as {{ vars.batch_id }} and {{ hooks.<hook_id>.result.json.status }}.
Hook results are flattened across steps in the scope (the latest hook with that id wins);
the file keeps them per step so a restart can drop the results of the steps it re-runs.
Written by `store` hooks, by every hook run, and by steps through StepResult.vars.

Rules:
  * The manifest stays the audit record. Nothing reads run_vars to decide a task's status.
  * Write run_vars first and the manifest second: a crash then leaves an extra value,
    never a manifest that claims an output that is missing.
  * One writer per task (steps run one at a time). Every mutation is saved atomically.
  * Values must be JSON-serializable and small. Keep large data in a file, store its path.
  * Never store credentials.

Inspect from bash:  jq '.vars' run_vars.json
"""

from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

import msgspec
from loguru import logger
from utils.file import atomic_save

if TYPE_CHECKING:
    from ingestion.core.models.task import TaskWorkspace

LOG = logger
RUN_VARS_FILENAME = "run_vars.json"
MAX_VALUE_BYTES = 256 * 1024


def _json_size(label: str, value: Any) -> int:
    try:
        return len(msgspec.json.encode(value))
    except TypeError as e:
        raise TypeError(f"{label} is not JSON-serializable: {e}") from e


class RunVars:
    """Persisted variables and hook results for one task run."""

    def __init__(self, path: Path | None = None, data: Mapping[str, Any] | None = None) -> None:
        """`path=None` keeps everything in memory (tests, or no workspace)."""
        data = data or {}
        self.path = path
        self._vars: dict[str, Any] = dict(data.get("vars") or {})
        self._hooks: dict[str, dict[str, Any]] = {
            step_id: dict(hooks) for step_id, hooks in (data.get("hooks") or {}).items()
        }

    @classmethod
    def for_workspace(cls, workspace: "TaskWorkspace | None") -> "RunVars":
        """Load <workspace>/run_vars.json, or start empty. A corrupt file raises, not resets."""
        if workspace is None:
            return cls()
        path = Path(workspace.path) / RUN_VARS_FILENAME
        if not path.is_file():
            return cls(path)
        try:
            return cls(path, msgspec.json.decode(path.read_bytes()))
        except msgspec.DecodeError as e:
            raise ValueError(f"Corrupt run vars file {path}: {e}") from e

    # ------------------------------------------------------------------ reads

    @property
    def vars(self) -> dict[str, Any]:
        return self._vars

    def hook_results(self) -> dict[str, Any]:
        """hook_id -> latest snapshot, across steps."""
        return {hid: snap for hooks in self._hooks.values() for hid, snap in hooks.items()}

    def scope(self) -> dict[str, Any]:
        """The template roots this file contributes."""
        return {"vars": self._vars, "hooks": self.hook_results()}

    # ----------------------------------------------------------------- writes

    def set_var(self, key: str, value: Any) -> None:
        self.update_vars({key: value})

    def update_vars(self, values: Mapping[str, Any]) -> None:
        for key, value in values.items():
            size = _json_size(f"run var {key!r}", value)
            if size > MAX_VALUE_BYTES:
                raise ValueError(
                    f"run var {key!r} is {size:_} bytes (limit {MAX_VALUE_BYTES:_}); "
                    "write it to a file and store the path instead"
                )
        self._vars.update(values)
        self.save()

    def clear_var(self, key: str) -> None:
        self._vars.pop(key, None)
        self.save()

    def set_hook(self, step_id: str, hook_id: str, snapshot: dict[str, Any]) -> None:
        if (size := _json_size(f"hook {hook_id!r} result", snapshot)) > MAX_VALUE_BYTES:
            LOG.warning(
                f"Hook '{hook_id}' snapshot is {size:_} bytes; run_vars.json is for small values"
            )
        self._hooks.setdefault(step_id, {})[hook_id] = snapshot
        self.save()

    def drop_hooks(self, step_ids: Iterable[str]) -> None:
        """Forget hook results of steps that are about to run again. Variables are kept."""
        for step_id in step_ids:
            self._hooks.pop(step_id, None)
        self.save()

    def save(self) -> None:
        if self.path is None:
            return
        payload = msgspec.json.encode({"vars": self._vars, "hooks": self._hooks})
        with atomic_save(self.path, mode="wb") as f:
            f.write(msgspec.json.format(payload, indent=2))
