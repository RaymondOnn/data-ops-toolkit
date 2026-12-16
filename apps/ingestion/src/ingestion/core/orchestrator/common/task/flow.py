"""Driver-side handling of finished worker steps."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import ray
from loguru import logger

from ingestion.core.contexts.task import START_STEP_ID
from ingestion.core.models.task import ExecutionStatus, Task
from ingestion.core.models.task.types import TaskIdentity, TaskRef
from ingestion.core.models.task.workspace import TaskWorkspace
from ingestion.core.orchestrator.common.task.outcome import (
    OutcomeResolution,
    resolve_outcome,
)
from ingestion.core.orchestrator.common.task.types import TaskTransition

if TYPE_CHECKING:
    from ingestion.core.contexts import ExecutionContext
    from ingestion.core.orchestrator.common.cache import TaskCache
    from ingestion.core.orchestrator.common.task.queue import TaskQueue
    from ingestion.core.orchestrator.common.task.timeout import TimeoutMonitor
    from ingestion.core.orchestrator.common.task.types import TaskResult

LOG = logger

DRIVER_WORKER_ID = "driver-reconciler"


class TaskFlow:
    """Polls finished Ray tasks, resolves their outcomes, and applies the result.

    Applying a resolution rotates the task's cache entry and, when the task has
    more work to do, pushes it back onto the queue.
    """

    def __init__(
        self,
        exec_ctx: ExecutionContext,
        cache: TaskCache,
        queue: TaskQueue,
        timeout: TimeoutMonitor,
        active_tasks: dict[str, ray.ObjectRef],
    ):
        self.exec_ctx = exec_ctx
        self.cache = cache
        self.queue = queue
        self.timeout = timeout
        self.active_tasks = active_tasks

    def advance(self) -> list[TaskTransition]:
        """Collects every finished task (non-blocking) and applies its outcome."""
        if not self.active_tasks:
            return []

        ready_refs, _ = ray.wait(
            list(self.active_tasks.values()),
            num_returns=len(self.active_tasks),
            timeout=0.0,
        )
        # Inverted on demand: active_tasks stays the single source of truth, so
        # zombie recovery popping from it can't leave a stale reverse entry.
        run_id_by_ref = {ref: run_id for run_id, ref in self.active_tasks.items()}

        transitions: list[TaskTransition] = []
        for ref in ready_refs:
            run_id = run_id_by_ref.get(ref)
            if not run_id:
                continue
            self.active_tasks.pop(run_id, None)

            try:
                transitions.append(self._process_result(run_id, ray.get(ref)))
            except Exception:
                LOG.exception(
                    f"Task dropped after outcome apply failure — manual reconciliation required: run_id={run_id}"
                )
        return transitions

    def _process_result(self, run_id: str, result: TaskResult) -> TaskTransition:
        metadata = result.metadata
        if metadata:
            task = Task(
                task_ref=metadata.to_ref(),
                worker_id=DRIVER_WORKER_ID,
                exec_ctx=self.exec_ctx,
            )
        else:
            # The worker crashed before loading metadata; a placeholder task
            # lets the FailedOutcome handler record the failure.
            LOG.error(f"Worker process failed during bootstrap for run {run_id}. Forcing failure.")
            task = self._build_placeholder_task(run_id)

        workspace, resolution = self._resolve_transition(task, result)
        return TaskTransition(task=task, workspace=workspace, signal=resolution.signal)

    def _build_placeholder_task(self, run_id: str) -> Task:
        ref = TaskRef(
            step_id=START_STEP_ID,
            status=ExecutionStatus.RUNNING,
            identity=TaskIdentity(
                job_id="unknown_job",
                dataset_id="unknown_dataset",
                partition_date="unknown_date",
                run_id=run_id,
            ),
        )
        return Task(task_ref=ref, worker_id=DRIVER_WORKER_ID, exec_ctx=self.exec_ctx)

    def _resolve_transition(
        self, task: Task, result: TaskResult
    ) -> tuple[TaskWorkspace, OutcomeResolution]:
        """Resolves a finished step into its next state and applies it."""
        workspace = TaskWorkspace(identity=task.task_ref.identity, exec_ctx=self.exec_ctx)
        running_key = task.task_ref.build(status=ExecutionStatus.RUNNING)
        resolution = resolve_outcome(
            task,
            workspace,
            result,
            retry_policy=self.exec_ctx.app.retry,
            load_cached_metadata=lambda: self.cache.get(running_key),
        )
        self._apply_transition(task, resolution)
        return workspace, resolution

    def _apply_transition(self, task: Task, resolution: OutcomeResolution) -> None:
        """Applies lock release, cache rotation and re-queueing for a resolution."""
        running_key = task.task_ref.build(status=ExecutionStatus.RUNNING)

        if resolution.release_dataset_lock:
            self.timeout.release_dataset_cache(task.run_id, task.dataset_id)

        if resolution.release_cache:
            # Terminal failure: nothing to rotate, so don't load metadata we won't use.
            self.cache.pop(running_key, None)
            return

        metadata = self.cache.get(running_key)

        overrides: dict[str, Any] = {"blocked_by": resolution.blocked_by}
        if resolution.next_attempt_ts:
            overrides["next_attempt_ts"] = resolution.next_attempt_ts
        if resolution.remarks:
            overrides["remarks"] = resolution.remarks
        if resolution.rollback_history:
            overrides["rollback_history"] = resolution.rollback_history
        if resolution.rollback_stack:
            overrides["rollback_stack"] = resolution.rollback_stack

        self.cache.transition_state(
            metadata,
            next_step_id=resolution.next_step_id,
            next_status=resolution.status,
            **overrides,
        )
        LOG.trace(
            "[DISPATCH] outcome cache updated",
            run_id=task.run_id,
            new_status=resolution.status.value,
        )

        if resolution.re_enqueue:
            self.queue.push(metadata)
