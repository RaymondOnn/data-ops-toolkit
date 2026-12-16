from __future__ import annotations

import time
import traceback
from typing import TYPE_CHECKING, Any, Protocol, Self, runtime_checkable

import msgspec
from clients.base import ClientCantConnect
from errors import (
    ErrorDisposition,
    ErrorDomain,
    HostUnreachable,
    TransientError,
)
from loguru import logger
from msgspec import Struct, field
from resilience.circuit_breaker.base import CircuitOpen
from utils.dates import current_timestamp

from ingestion.core.contexts.task import START_STEP_ID
from ingestion.core.models.task import (
    BLOCKED_MARKER,
    RETRY_MARKER,
    BlockedInfo,
    ExecutionStatus,
    RetryInfo,
    Task,
    TaskManifestFile,
    TaskManifestView,
    TaskSignal,
    TaskWorkspace,
)
from ingestion.utils.constants import STRIP_TZ_FOR_DB
from ingestion.utils.dates import epoch_to_iso
from ingestion.utils.exceptions import (
    OutOfDiskSpace,
    RollbackRequired,
    ServiceUnavailable,
    TryAgainLater,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from resilience.retry.policy import RetryPolicy

    from ingestion.core.orchestrator.common.task.types import TaskMetadata, TaskResult
    from ingestion.extras.quarantine.types import QuarantineResult

LOG = logger


class ExceptionContext(Struct, frozen=True):
    """Serializable failure description that outcome handlers consume.

    Replaces the live Exception object at the driver boundary. Every field
    is already on TaskResult, so constructing this costs nothing and
    preserves the worker's traceback without rebuilding the exception.
    """

    type: str
    message: str
    payload: dict[str, Any] = field(default_factory=dict)
    traceback: str | None = None
    disposition: ErrorDisposition | None = None
    domain: ErrorDomain | None = None

    def is_a(self, *types: type) -> bool:
        """True if error_type names any of the given classes."""
        return self.type in {t.__name__ for t in types}

    def get(self, key: str, default: Any = None) -> Any:
        """Read a field from the worker payload."""
        return self.payload.get(key, default)

    @classmethod
    def from_result(cls, result: TaskResult) -> Self | None:
        """Build a context from a failed TaskResult, or None on success."""
        if result.success:
            return None
        return cls(
            type=result.error_type or "UnknownError",
            message=result.error_message or "",
            payload=dict(result.error_payload),
            traceback=result.error_traceback,
            disposition=(
                ErrorDisposition(result.error_disposition) if result.error_disposition else None
            ),
            domain=ErrorDomain(result.error_domain) if result.error_domain else None,
        )


class OutcomeResolution(Struct, frozen=True):
    """Action directive produced by evaluating task execution outcomes."""

    status: ExecutionStatus
    action: str  # 'success' | 'progress' | 'retry' | 'blocked' | 'failed' | 'rollback'
    next_step_id: str | None = None
    next_attempt_ts: str | None = None
    remarks: str | None = None
    blocked_by: str | None = None
    rollback_stack: list[str] = field(default_factory=list)
    rollback_history: dict[str, str] = field(default_factory=dict)
    signal: TaskSignal | None = None
    re_enqueue: bool = False
    release_cache: bool = False
    release_dataset_lock: bool = False


# 1. Define the Protocol (Pure evaluation without TaskManager coupling)
@runtime_checkable
class TaskOutcome(Protocol):
    status: ExecutionStatus

    def evaluate(self, task: Task, ctx: Any = None) -> OutcomeResolution:
        """Evaluates outcome and returns an OutcomeResolution."""
        ...


_RETRYABLE_EXCEPTIONS = frozenset(
    {
        ServiceUnavailable.__name__,
        TryAgainLater.__name__,
        TransientError.__name__,
        HostUnreachable.__name__,
        ClientCantConnect.__name__,
        CircuitOpen.__name__,
        OutOfDiskSpace.__name__,
    }
)


def is_retryable(
    workspace: TaskWorkspace,
    exc_ctx: ExceptionContext,
    policy: RetryPolicy,
) -> bool:
    """Check if error is retryable."""
    manifest = TaskManifestFile.load(workspace)
    if not policy.allows(manifest.retry_count):
        LOG.debug(f"Retry exhausted for {manifest.run_id} (attempts={manifest.retry_count})")
        return False

    now = current_timestamp(naive=STRIP_TZ_FOR_DB)
    midnight = now.replace(hour=23, minute=59, second=59, microsecond=0)
    if now >= midnight:
        LOG.debug(f"Retry refused: past midnight for {manifest.run_id}")
        return False

    return (
        exc_ctx.disposition is ErrorDisposition.TRANSIENT or exc_ctx.type in _RETRYABLE_EXCEPTIONS
    )


def is_complete(task: Task, workspace: TaskWorkspace) -> bool:
    """Check if task is complete."""
    manifest = TaskManifestFile.load(workspace)
    view = TaskManifestView(manifest)
    required_step_ids = {START_STEP_ID, *task.context.get_step_ids()}
    completed_step_ids = set(view.completed_step_ids)
    return required_step_ids == completed_step_ids


# 2. Standalone Outcomes that produce directives


class SuccessOutcome:
    status = ExecutionStatus.SUCCESS

    def evaluate(self, task: Task, workspace: TaskWorkspace, ctx: Any = None) -> OutcomeResolution:
        TaskManifestFile.update(workspace=workspace, updates={"status": self.status.value})
        LOG.success(f"Task {task.run_id} completed successfully")
        return OutcomeResolution(
            status=self.status,
            action="success",
            signal=TaskSignal.DONE,
            release_dataset_lock=True,
            re_enqueue=False,
        )


class ProgressOutcome:
    status = ExecutionStatus.WAITING

    def evaluate(self, task: Task, workspace: TaskWorkspace, ctx: Any = None) -> OutcomeResolution:
        manifest = TaskManifestFile.load(workspace)
        current_step_id = task.task_ref.step_id or task.target_step_id
        rollback_stack = list(getattr(manifest, "rollback_stack", []))
        standard_next_step_id = task.context.get_next_step_id(current_step_id)

        if rollback_stack:
            target_return_step = rollback_stack[-1]
            if standard_next_step_id == target_return_step or not standard_next_step_id:
                next_step_id = rollback_stack.pop()
            else:
                next_step_id = standard_next_step_id
        else:
            if not standard_next_step_id:
                # _conclude_outcome only reaches ProgressOutcome when is_complete()
                # is False, so a non-terminal step with no next step is a config
                # error, not end-of-pipeline. End-of-pipeline is SuccessOutcome.
                raise ValueError(
                    f"No next step found after '{current_step_id}' "
                    f"within range [{task.context.from_step} .. {task.context.to_step or 'end'}]"
                )
            next_step_id = standard_next_step_id

        TaskManifestFile.update(
            workspace=workspace,
            updates={
                "status": self.status.value,
                "current_step_id": next_step_id,
                "rollback_stack": rollback_stack,
            },
        )
        LOG.info(f"Task {task.run_id} progressing to {next_step_id}")
        return OutcomeResolution(
            status=self.status,
            action="progress",
            next_step_id=next_step_id,
            rollback_stack=rollback_stack,
            signal=TaskSignal.SYNC,
            re_enqueue=True,
        )


class QuarantineOutcome:
    """Evaluates task execution when data rows were quarantined (both soft and hard)."""

    def evaluate(
        self,
        task: Task,
        workspace: TaskWorkspace,
        quarantine: QuarantineResult | None = None,
        exc_ctx: ExceptionContext | None = None,
    ) -> OutcomeResolution:
        from ingestion.services.metastore.quarantine import QuarantineStore

        # 1. HARD FAILURE: Threshold breached -> Delegate directly to FailedOutcome
        if exc_ctx is not None:
            LOG.error(f"Task {task.run_id} QUARANTINE BREACH: {exc_ctx.message}")
            return FailedOutcome().evaluate(task, workspace, exc_ctx)

        if quarantine is None:
            raise ValueError("QuarantineOutcome needs either exc_ctx (trip) or quarantine (soft).")

        # 2. SOFT QUARANTINE: Record remarks and delegate to Success or Progress
        remarks = (
            f"Quarantined {quarantine.quarantined_rows}/{quarantine.total_rows} rows "
            f"({quarantine.error_pct:.2%}) to {QuarantineStore.TABLE}"
        )
        LOG.warning(f"Task {task.run_id} [{task.task_ref.step_id}]: {remarks}")

        # Delegate pipeline progression while preserving remarks in the manifest
        if is_complete(task, workspace):
            resolution = SuccessOutcome().evaluate(task, workspace)
        else:
            resolution = ProgressOutcome().evaluate(task, workspace)

        # Attach quarantine summary remarks to the resolution & manifest
        TaskManifestFile.update(workspace=workspace, updates={"remarks": remarks})
        return msgspec.structs.replace(resolution, remarks=remarks)


class RetryOutcome:
    status = ExecutionStatus.RETRY

    def __init__(self, policy: RetryPolicy) -> None:
        self.policy = policy

    def evaluate(
        self, task: Task, workspace: TaskWorkspace, exc_ctx: ExceptionContext
    ) -> OutcomeResolution:
        LOG.trace(
            "[DISPATCH] execute transient error",
            run_id=task.run_id,
            error_type=exc_ctx.type,
            error=exc_ctx.message,
        )
        manifest = TaskManifestFile.load(workspace)
        retry_count = manifest.retry_count
        wait_secs = self.policy.delay(retry_count, hint=exc_ctx.payload.get("wait_seconds"))
        remarks = f"Transient error, retrying (attempt {retry_count + 1})"

        retry_info = RetryInfo(
            retry_at=current_timestamp(naive=True).isoformat(),
            reason=exc_ctx.message,
            wait_seconds=wait_secs,
            attempt=retry_count + 1,
        )

        TaskManifestFile.update(
            workspace=workspace,
            updates={
                "status": self.status.value,
                "retry_info": retry_info,
                "blocked_info": None,
                "error": {"message": exc_ctx.message, "type": exc_ctx.type},
            },
        )
        workspace.write_text(
            RETRY_MARKER,
            msgspec.json.encode(retry_info).decode(),
        )
        workspace.remove_marker(BLOCKED_MARKER)

        return OutcomeResolution(
            status=self.status,
            action="retry",
            next_attempt_ts=epoch_to_iso(time.time() + wait_secs),
            remarks=remarks,
            signal=TaskSignal.SYNC,
            re_enqueue=True,
        )


class BlockedOutcome:
    status = ExecutionStatus.BLOCKED

    def evaluate(
        self, task: Task, workspace: TaskWorkspace, exc_ctx: ExceptionContext
    ) -> OutcomeResolution:
        if is_disk := (exc_ctx.type == OutOfDiskSpace.__name__):
            LOG.trace(
                "[DISPATCH] execute disk pressure",
                run_id=task.run_id,
                disk_usage=exc_ctx.payload.get("disk_usage", "unknown"),
            )
            blocked_by = "DISK_PRESSURE"
            remarks = f"Disk full ({exc_ctx.payload.get('disk_usage', 0):.1f}%))"
        else:
            blocked_by = exc_ctx.payload.get("service_name", "UNKNOWN_SERVICE")
            remarks = f"Service '{blocked_by}' unavailable"

        blocked_info = BlockedInfo(
            blocked_by=blocked_by,
            reason=exc_ctx.message,
            disk_usage=exc_ctx.payload.get("disk_usage", 0.0) if is_disk else None,
            service=blocked_by if not is_disk else None,
        )

        TaskManifestFile.update(
            workspace=workspace,
            updates={
                "status": self.status.value,
                # "blocked_by": blocked_by,
                "blocked_info": blocked_info,
                "retry_info": None,
                "error": {
                    "message": exc_ctx.message,
                    "type": exc_ctx.type,
                    **(
                        {"disk_usage": exc_ctx.payload.get("disk_usage", 0)}
                        if is_disk
                        else {"service": blocked_by}
                    ),
                },
            },
        )
        workspace.create_marker(BLOCKED_MARKER)
        workspace.remove_marker(RETRY_MARKER)
        LOG.warning(f"Task {task.run_id} BLOCKED: {remarks}")
        wait_secs = exc_ctx.payload.get("wait_seconds", 60)

        return OutcomeResolution(
            status=self.status,
            action="blocked",
            blocked_by=blocked_by,
            next_attempt_ts=epoch_to_iso(time.time() + wait_secs),
            remarks=remarks,
            signal=TaskSignal.SYNC,
            re_enqueue=True,
        )


class FailedOutcome:
    status = ExecutionStatus.FAILED

    def evaluate(
        self, task: Task, workspace: TaskWorkspace, exc_ctx: ExceptionContext
    ) -> OutcomeResolution:
        step_id = task.task_ref.step_id or task.target_step_id

        # Resolve activity directly via StepContext
        stage_name = None
        try:
            step = task.context.get_step(step_id)
            stage_name = step.activity_type if step else None
        except Exception as stage_err:
            LOG.warning(f"Could not resolve activity for step '{step_id}': {stage_err}")

        if exc_ctx.type == TimeoutError.__name__:
            LOG.trace(
                "[DISPATCH] execute timeout",
                run_id=task.run_id,
                step=task.task_ref.step_id,
            )
        else:
            LOG.trace(
                "[DISPATCH] execute exception",
                run_id=task.run_id,
                step=task.task_ref.step_id,
                error_type=exc_ctx.type,
                error=exc_ctx.message,
            )
        TaskManifestFile.update(
            workspace=workspace,
            updates={
                "status": self.status.value,
                "error": {
                    "step_id": task.task_ref.step_id,
                    "activity_type": stage_name,
                    "message": exc_ctx.message,
                    "error_type": exc_ctx.type,
                    "traceback": exc_ctx.traceback,
                },
            },
        )
        LOG.error(f"Task {task.run_id} FAILED at {task.task_ref.step_id}. Error: {exc_ctx.message}")

        return OutcomeResolution(
            status=self.status,
            action="failed",
            signal=TaskSignal.FAIL,
            release_dataset_lock=True,
            release_cache=True,
            re_enqueue=False,
        )


class RollbackOutcome:
    status = ExecutionStatus.WAITING

    def evaluate(
        self,
        task: Task,
        workspace: TaskWorkspace,
        exc_ctx: ExceptionContext,  # RollbackRequired,
        cached_metadata: TaskMetadata | None = None,
    ) -> OutcomeResolution:
        LOG.trace(
            "[DISPATCH] execute rollback",
            run_id=task.run_id,
            step=task.task_ref.step_id,
            error=exc_ctx.message,
        )

        target_step_id = exc_ctx.payload["target_step_id"]
        metadata = cached_metadata
        if not metadata or target_step_id in metadata.rollback_history:
            LOG.error(
                f"Maximum rollback reached or metadata missing for {target_step_id}. Dropping to Failure."
            )
            return FailedOutcome().evaluate(task, workspace, exc_ctx=exc_ctx)

        origin_step_id = task.task_ref.step_id or task.target_step_id
        manifest = TaskManifestFile.load(workspace)
        rollback_stack = list(
            metadata.rollback_stack
            if hasattr(metadata, "rollback_stack") and metadata.rollback_stack
            else getattr(manifest, "rollback_stack", [])
        )

        # Recursion safety bounds check
        if len(rollback_stack) >= 20 or rollback_stack.count(origin_step_id) >= 5:
            LOG.error(
                f"Maximum rollback stack depth or loop limit reached for {origin_step_id}. Dropping to Failure."
            )
            return FailedOutcome().evaluate(task, workspace, exc_ctx=exc_ctx)

        rollback_stack.append(origin_step_id)

        # Prepare updates
        updated_history = dict(metadata.rollback_history)
        updated_history[target_step_id] = current_timestamp().isoformat()
        TaskManifestFile.update(
            workspace=workspace,
            updates={
                "status": self.status.value,
                "current_step_id": target_step_id,
                "rollback_stack": rollback_stack,
                "rollback_history": updated_history,
            },
        )

        return OutcomeResolution(
            status=self.status,
            action="rollback",
            next_step_id=target_step_id,
            rollback_history=updated_history,
            rollback_stack=rollback_stack,
            remarks=f"Rolled back task to step {target_step_id}",
            signal=TaskSignal.SYNC,
            re_enqueue=True,
        )


def resolve_outcome(
    task: Task,
    workspace: TaskWorkspace,
    result: TaskResult,
    *,
    retry_policy: RetryPolicy,
    load_cached_metadata: Callable[[], TaskMetadata],
) -> OutcomeResolution:
    """Classifies a worker result and returns the resolution to apply.

    Each outcome handler writes the task manifest as part of `evaluate`; this
    function only chooses which handler runs. Any crash while resolving falls
    back to FailedOutcome so a bad result can never leave a task unresolved.

    Args:
        task: The task the worker just finished a step for.
        workspace: The task's workspace, where manifests are read and written.
        result: The worker's TaskResult.
        retry_policy: Decides whether a transient error may be retried.
        load_cached_metadata: Lazily loads the task's hot-cache metadata. Only
            the rollback path needs it, so it is not read for other outcomes.
    """
    # Local import: ingestion.extras.quarantine.types is only imported under
    # TYPE_CHECKING at module level, so keep the runtime import out of load time.
    from ingestion.extras.quarantine.types import QuarantineThresholdExceeded

    exc_ctx = ExceptionContext.from_result(result)

    try:
        resolution: OutcomeResolution
        match exc_ctx:
            case None:
                manifest = TaskManifestFile.load(workspace)
                view = TaskManifestView(manifest)
                step_id = task.task_ref.step_id or task.target_step_id
                payload = view.get_payload_for_step(step_id)
                quarantine = getattr(payload, "quarantine", None) if payload else None

                if quarantine and quarantine.quarantined_rows > 0:
                    resolution = QuarantineOutcome().evaluate(
                        task, workspace, quarantine=quarantine
                    )
                elif is_complete(task, workspace):
                    resolution = SuccessOutcome().evaluate(task, workspace)
                else:
                    resolution = ProgressOutcome().evaluate(task, workspace, None)
            case ExceptionContext(type=QuarantineThresholdExceeded.__name__):
                resolution = QuarantineOutcome().evaluate(task, workspace, exc_ctx=exc_ctx)
            case ExceptionContext(type=RollbackRequired.__name__):
                resolution = RollbackOutcome().evaluate(
                    task, workspace, exc_ctx, load_cached_metadata()
                )
            case (
                ExceptionContext(type=OutOfDiskSpace.__name__)
                | ExceptionContext(type=ServiceUnavailable.__name__)
            ):
                resolution = BlockedOutcome().evaluate(task, workspace, exc_ctx)
            case _ if is_retryable(workspace, exc_ctx=exc_ctx, policy=retry_policy):
                resolution = RetryOutcome(retry_policy).evaluate(task, workspace, exc_ctx)
            case _:
                resolution = FailedOutcome().evaluate(task, workspace, exc_ctx)
        return resolution
    except Exception as exc:
        LOG.exception(f"Outcome resolution crashed for run {task.run_id}; falling back to FAILED")
        return FailedOutcome().evaluate(
            task,
            workspace,
            ExceptionContext(
                type="OutcomeResolutionError",
                message=f"{type(exc).__name__}: {exc}",
                traceback=traceback.format_exc(),
            ),
        )
