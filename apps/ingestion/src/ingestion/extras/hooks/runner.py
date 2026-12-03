"""Hook runner. Imports nothing from ingestion.core.

Core owns the run variables and builds the manifest-derived scope; it hands the runner both,
and the runner only relies on the small HookVars protocol below.
"""

import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any, Literal, Protocol

import msgspec
from loguru import logger
from utils.template import evaluate, render_runtime

from .hooks import Hook
from .types import ActivityHooks, HookAction, HookOnFailure, HookRecord, HookStatus

LOG = logger


class HookVars(Protocol):
    """Run variables as the runner needs them (core implements this as RunVars)."""

    def scope(self) -> dict[str, Any]: ...  # {"vars": ..., "hooks": ...}
    def set_hook(self, step_id: str, hook_id: str, snapshot: dict[str, Any]) -> None: ...
    def set_var(self, key: str, value: Any) -> None: ...
    def clear_var(self, key: str) -> None: ...


# step_id -> everything hooks may read except `vars` / `hooks`: the identity values (job_id,
# run_id, dataset_id, partition_date, workspace_dir), `manifest`, `steps` and `upstream`.
BaseScope = Callable[[str | None], Mapping[str, Any]]


class HookRunner:
    """Executes the hooks of a step.

    Every outcome is recorded in the run variables (and so on disk), which is also where
    `{{ hooks.<id>... }}` and `{{ vars.<key> }}` read from.
    """

    def __init__(self, run_vars: HookVars, base_scope: BaseScope):
        self.vars = run_vars
        self._base_scope = base_scope
        self._step_id = ""
        self._static: Mapping[str, Any] | None = None
        self._extra: list[dict[str, Any]] = []  # `loop` / `params` layers, innermost last

    # ------------------------------------------------------------------
    # Scope for {{ ... }} and `if:`
    # ------------------------------------------------------------------

    def _refresh(self, step_id: str | None = None) -> None:
        """Snapshot what only changes between phases (manifest, step payloads)."""
        self._step_id = step_id or ""
        self._static = dict(self._base_scope(step_id))

    @property
    def scope(self) -> dict[str, Any]:
        """The phase snapshot, the live `vars` and `hooks` roots, and any `loop` / `params`."""
        if self._static is None:
            self._refresh()
        merged = {**(self._static or {}), **self.vars.scope()}
        for layer in self._extra:  # innermost last, so it wins
            merged.update(layer)
        return merged

    @contextmanager
    def scoped(self, **names: Any) -> Iterator[None]:
        """Add names (`loop`, `params`) to the scope while a loop iteration or routine runs."""
        self._extra.append(names)
        try:
            yield
        finally:
            self._extra.pop()

    # ------------------------------------------------------------------
    # Running hooks
    # ------------------------------------------------------------------

    def run_hooks(
        self,
        step_id: str,
        phase: Literal["pre", "post"],
        hooks: ActivityHooks | None,
    ) -> None:
        """Run the `pre` or `post` hooks of a step, applying each hook's on_failure policy."""
        actions: list[HookAction] = getattr(hooks, phase) if hooks else []
        if not actions:
            return

        self._refresh(step_id)
        LOG.info(f"Executing {len(actions)} {phase}-hooks for step '{step_id}'...")

        for i, action in enumerate(actions):
            self.run_one(action, action.id or f"anonymous_{phase}_{i}")

    def run_one(self, action: HookAction, hook_id: str, depth: int = 0) -> HookRecord:
        """Run one action and record it: running, then success, failed or skipped.

        A failure (including a broken `if:` expression) is recorded first. The action's own
        `on_failure` then decides: `abort` re-raises; `warn` and `skip` log it and carry on,
        and the record still says `failed`. Loop children and routine actions come through
        here too, so the policy and the recording are the same everywhere.
        """
        t0 = time.perf_counter()
        try:
            if not self._should_run(action):
                LOG.debug(f"Skipping hook {hook_id} due to condition: {action.if_}")
                return self.record(
                    HookRecord(id=hook_id, status=HookStatus.SKIPPED, condition=action.if_)
                )
            self.record(HookRecord(id=hook_id, status=HookStatus.RUNNING))
            result = self._execute_action(action, _depth=depth)
        except Exception as e:
            failed = self.record(
                HookRecord(
                    id=hook_id,
                    status=HookStatus.FAILED,
                    error=str(e),
                    error_type=type(e).__name__,
                    duration_secs=time.perf_counter() - t0,
                )
            )
            match action.on_failure:
                case HookOnFailure.ABORT:
                    LOG.exception(f"  ❌ Hook {hook_id} failed (abort)")
                    raise
                case HookOnFailure.WARN:
                    LOG.warning(f"  ⚠️ Hook {hook_id} failed (warn): {e}")
                case HookOnFailure.SKIP:
                    LOG.debug(f"  ⏭️ Hook {hook_id} failed (skip): {e}")
            return failed
        return self.record(
            HookRecord(
                id=hook_id,
                status=HookStatus.SUCCESS,
                result=result,
                duration_secs=time.perf_counter() - t0,
            )
        )

    def record(self, rec: HookRecord) -> HookRecord:
        """Persist a hook's outcome under the current step; returns `rec`."""
        snapshot = {**msgspec.to_builtins(rec), "is_success": rec.is_success}
        self.vars.set_hook(self._step_id, rec.id, snapshot)
        return rec

    def _should_run(self, action: HookAction) -> bool:
        if not action.if_:
            return True
        return bool(evaluate(action.if_, self.scope))

    def _execute_action(self, action: HookAction, _depth: int = 0) -> Any:
        """Render {{ ... }} placeholders, then dispatch to the registered hook function."""
        raw = msgspec.to_builtins(action)
        # Child actions are rendered one at a time, when each runs: they may use {{ loop.item }},
        # {{ params.x }} or results of earlier children that do not exist yet.
        children = raw.pop("steps", [])
        rendered = render_runtime(raw, self.scope)
        rendered["steps"] = children
        rendered_action = msgspec.convert(rendered, type=type(action))
        return Hook.run(action.type, runner=self, action=rendered_action, _depth=_depth)
