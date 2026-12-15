from __future__ import annotations

import time
import traceback
from typing import TYPE_CHECKING, Any

import ray
from filelock import FileLock
from loguru import logger
from utils.dates import seconds_diff

from ingestion.core.activities.contracts.activity import disk_free_activities
from ingestion.core.activities.models import WriteMode
from ingestion.core.activities.types import ActivityType
from ingestion.core.contexts.task import START_STEP_ID
from ingestion.core.models.task import ExecutionStatus, Task
from ingestion.core.models.task.manifest import TaskManifestFile, TaskManifestView
from ingestion.core.models.task.types import TaskIdentity, TaskRef
from ingestion.core.models.task.workspace import TaskWorkspace
from ingestion.core.orchestrator.common.task.compute import Compute
from ingestion.core.orchestrator.common.task.executor import process_stage_task
from ingestion.core.orchestrator.common.task.queue import TaskQueue
from ingestion.core.orchestrator.common.task.types import (
    TaskCompletion,
    TaskMetadata,
    TaskResult,
)
from ingestion.extras.quarantine.types import QuarantineThresholdExceeded
from ingestion.services.connectors.factory import ServiceFactory
from ingestion.services.health import SystemMonitor
from ingestion.services.health.service.breakers import configure_service_breakers
from ingestion.utils.common import short_hash
from ingestion.utils.dates import end_of_day_timestamp
from ingestion.utils.exceptions import (
    OutOfDiskSpace,
    RollbackRequired,
    ServiceUnavailable,
)

if TYPE_CHECKING:
    from ingestion.core.contexts import ExecutionContext
    from ingestion.core.orchestrator.common.cache import TaskCache
    from ingestion.core.orchestrator.common.task.timeout import TimeoutMonitor
    from ingestion.core.orchestrator.contracts.policies import (
        AdmissionPolicy,
        MaintenancePolicy,
    )

from .outcome import (
    BlockedOutcome,
    ExceptionContext,
    FailedOutcome,
    OutcomeResolution,
    ProgressOutcome,
    QuarantineOutcome,
    RetryOutcome,
    RollbackOutcome,
    SuccessOutcome,
    is_complete,
    is_retryable,
)

LOG = logger
PROBE_RETRY_SECS = 60


class TaskManager:
    """Orchestration Control Plane for task queuing and dispatch.

    Decision: Centralized Resource Awareness.
    The TaskManager combines logical admission control (AdmissionPolicy),
    hardware resource management (Compute), and external health (Registry)
    to verify tasks are only dispatched when the environment is ready.
    """

    def __init__(
        self,
        exec_ctx: ExecutionContext,
        cache: TaskCache,
        timeout_monitor: TimeoutMonitor,
        admission_policy: AdmissionPolicy,
        maintenance_policy: MaintenancePolicy,
    ):
        """Initializes the TaskManager and provisions workspace roots.

        Args:
            exec_ctx: The global execution context for the run.
            state_store: Persistence layer for syncing job status to SQL.
            admission_policy: Logic for task queuing and deduplication.
            maintenance_policy: Logic for zombie detection and cleanup.
            cache_dir: Local path for the hot cache database.

        Raises:
            TypeError: If the ExecutionContext is not serializable for Ray.
        """
        self.exec_ctx = exec_ctx
        self.cache = cache
        self.timeout = timeout_monitor
        self.admission_policy = admission_policy
        self.maintenance_policy = maintenance_policy

        # Decentralized: TaskManager owns the active and data zones
        self.exec_ctx.active_path.mkdir(parents=True, exist_ok=True)
        self.exec_ctx.data_path.mkdir(parents=True, exist_ok=True)

        # 2. Start the Global Registry (Diskcache)
        # This ensures the shared cache path exists for all Ray workers
        self.service_breakers = configure_service_breakers(snapshot_dir=self.exec_ctx.health_path)
        self.queue = TaskQueue(self.exec_ctx.task_queue_config)
        self.system = SystemMonitor(self.exec_ctx.workspace_dir)

        self._loop_counter = 0
        self.lock = FileLock(self.exec_ctx.lock_file)
        self._compute: Compute | None = None

        # Track state to prevent log spamming on every tick
        self._last_summary_state: tuple[int, bool] = (0, False)

        # Decision: Probing Cooldown.
        self._next_probe_at: dict[str, float] = {}

        # Track disk recovery attempts
        self._disk_recovery_attempts: int = 0

        try:
            self.exec_ctx.verify_serializable()
        except Exception as e:
            # If the context is not serializable, we cannot proceed with Ray workers.
            # Log the error and raise an exception to prevent silent failures.
            LOG.error(
                "Failed to start Ray workers due to unserializable context",
                error=str(e),
            )
            raise TypeError(f"ExecutionContext is not serializable: {e}") from e
        # Local tracker for active Ray tasks (run_id -> ObjectRef)
        self._active_tasks: dict[str, ray.ObjectRef] = {}
        # Reverse map for O(1) lookup: ObjectRef -> run_id
        self._ref_to_run_id: dict[ray.ObjectRef, str] = {}

    # def _get_midnight_ts(self) -> float:
    #     """Calculates the Unix timestamp for 23:59:59 of the current day.

    #     Decision: Temporal Boundaries.
    #     Used to reconcile 'stuck' BLOCKED tasks. If a service outage lasts
    #     until midnight, we fail the tasks to prevent them from contaminating
    #     the next day's schedule.

    #     Returns:
    #         float: Unix timestamp for 23:59:59.
    #     """
    #     now = current_timestamp(naive=True)
    #     midnight = now.replace(hour=23, minute=59, second=59, microsecond=0)
    #     return midnight.timestamp()

    @property
    def active_tasks(self) -> dict[str, ray.ObjectRef]:
        """Expose active tasks mapping for the Janitor.

        Returns:
            dict: A mapping of Ray ObjectRefs to internal Task cache keys.

        Notes:
        - Blocked tasks are held in the 'active/' workspace to allow for seamless
        recovery once infrastructure outages are resolved.
        """
        return self._active_tasks

    @property
    def compute(self) -> Compute:
        """Lazy-loaded compute resource coordinator.

        Returns:
            Compute: The resource manager for Ray worker lifecycle.
        """
        # Lazy loaded to save memory on lightweight CLI runs
        if self._compute is None:
            self._compute = Compute(self.exec_ctx)
        return self._compute

    def enqueue(self, task_ref: TaskRef, config_file_path: str) -> TaskRef | None:
        """Validates and adds a task to the persistent queue.

        Args:
            task_ref: Routing and identity handle for the task.
            config_file_path: Path to the serialized TaskContext.

        Returns:
            TaskRef | None: The queued reference, or None if admission failed.
        """
        if task_ref.status != ExecutionStatus.WAITING:
            task_ref = task_ref.with_updates(
                status=ExecutionStatus.WAITING,
            )

        # Create timeout state
        timeout_state = self.timeout.create_timeout_state(task_ref=task_ref)

        meta = TaskMetadata.from_ref(
            task_ref,
            config_file_path,
        )
        is_snapshot = (
            meta.mode in (WriteMode.SNAPSHOT, WriteMode.FULL_REFRESH, "snapshot", "append")
            if meta.mode
            else False
        )
        if is_snapshot and meta.expires_at is None:
            meta.expires_at = end_of_day_timestamp()

        meta.scheduled_at = time.time()
        meta.timeout_state = timeout_state

        if self.admission_policy.admit(self.cache, self.lock, meta):
            LOG.info(
                "Queued Task",
                run_id=task_ref.identity.run_id,
                step_id=task_ref.step_id,
            )

            # Push to queue with priority and group (concurrency control per job)
            self.queue.push(meta)

            return task_ref
        return None

    def dispatch(self) -> None:
        """Main dispatch loop: reconciles resource status and spawns workers.

        Notes:
        - Higher priority on stages that reduce disk usage to verify the
        system clears its local disk backlog before ingesting more data.
        """

        def _score_task(item: tuple[str, TaskMetadata]):
            return self.queue.calculate_priority(item[1])

        now_ts = time.time()

        # Check if we're in shut down mode
        if self.exec_ctx.stop_at_ts is not None:
            LOG.trace("[DISPATCH] shut down", reason="stop_at_ts")
            return

        LOG.trace("[DISPATCH] cycle start", queue_size=self.queue.backend.size())

        if self.queue.is_empty():
            LOG.trace("[DISPATCH] Task queue is empty. Skipping current dispatch cycle...")
            return

        dispatch_count = 0

        queue_items = list(self.queue.items())
        queue_items.sort(key=_score_task)
        for msg_id, metadata in queue_items:
            if metadata.run_id in self.active_tasks:
                continue

            if not self._is_task_ready(metadata, now_ts):
                LOG.info(
                    "Task is not ready for dispatch",
                    run_id=metadata.run_id,
                    step=metadata.current_step_id,
                )
                continue

            # Constraint 1: Check standard compute pool allocation (CPU/RAM thresholds via Compute)
            stage_enum = ActivityType(metadata.current_stage)
            if not self.compute.has_capacity(stage_enum):
                LOG.trace(
                    f"Compute saturation reached. Pausing scheduling ring at step: {metadata.current_step_id}"
                )
                break

            popped = self.queue.pop_by_key(msg_id)
            if not popped:
                continue
            p_msg_id, p_metadata = popped

            self._dispatch_task(task_meta=p_metadata, msg_id=p_msg_id)
            dispatch_count += 1

        if dispatch_count > 0:
            LOG.debug(f"Tick Summary: Dispatched {dispatch_count} tasks.")

    def _is_task_ready(self, task_meta: TaskMetadata, now_ts: float) -> bool:
        """Check if task is ready for dispatch."""
        # Only allow disk-light tasks
        if task_meta.current_stage not in disk_free_activities() and self.system.is_disk_blocked():
            LOG.warning(
                "Blocked disk-intensive task due to disk pressure",
                run_id=task_meta.run_id,
            )
            return False
        LOG.trace("Disk Space Check: PASSED")

        # SCHEDULE_TO_START warning (not failure)
        elapsed = now_ts - task_meta.scheduled_at
        threshold = self.timeout.get_schedule_warning_threshold(task_meta.current_step_id)
        if elapsed > threshold:
            # cache_key = TaskMetadata.generate_cache_key()
            # if cache_key not in self._schedule_warning_logged:
            LOG.warning(
                "Task exceeded SCHEDULE_TO_START threshold",
                run_id=task_meta.run_id,
                step=task_meta.current_step_id,
                waited_seconds=elapsed,
                threshold_seconds=threshold,
            )
            # self._schedule_warning_logged.add(cache_key)
        LOG.trace("Queue Age Check: PASSED")

        # Early Exit: Check for RETRY or BLOCKED status
        if task_meta.status not in (
            ExecutionStatus.RETRY,
            ExecutionStatus.BLOCKED.value,
        ):
            return True

        # Check for BLOCKED status - service outage
        if task_meta.blocked_by:
            if task_meta.next_attempt_ts and seconds_diff(task_meta.next_attempt_ts, now_ts) < 0:
                return False
            return self._service_has_recovered(task_meta)
        # task_meta.next_attempt_ts = None
        LOG.trace("Blocked Tasks Check: SKIPPED")

        # For RETRY status, check if next_attempt_ts has passed
        if task_meta.next_attempt_ts is not None:
            if seconds_diff(task_meta.next_attempt_ts, now_ts) < 0:
                LOG.debug(
                    "Task is not ready for retry",
                    run_id=task_meta.run_id,
                )
                return False
            # Clear the retry timestamp since we're about to dispatch
            task_meta.next_attempt_ts = None
        LOG.trace("Retry Task Check: PASSED")

        return True

    def _dispatch_task(self, task_meta: TaskMetadata, msg_id) -> None:
        """Dispatch a single task to a worker."""

        LOG.trace(
            "[DISPATCH] attempting",
            run_id=task_meta.run_id,
            step=task_meta.current_step_id,
        )

        # Update the registry / cache with the UPDATED metadata
        with self.lock:
            new_key = self.cache.transition_state(task_meta, next_status=ExecutionStatus.DISPATCHED)

        def _cleanup_dispatch_state(future=None) -> None:
            self._active_tasks.pop(task_meta.run_id, None)

        # Submit to ray cluster
        ref = process_stage_task.remote(
            f"{task_meta.current_step_id}_{short_hash(8)}",
            self.exec_ctx,
            task_meta.generate_cache_key(),
        )
        self.active_tasks[task_meta.run_id] = ref
        self._ref_to_run_id[ref] = task_meta.run_id
        LOG.success("Dispatching task", run_id=task_meta.run_id)
        LOG.trace(
            "[DISPATCH] spawn succeeded",
            run_id=task_meta.run_id,
            ref=str(ref),
            new_key=new_key,
        )

        # 3. Acknowledge and clear the message from the queue immediately
        # if hasattr(ref, "_on_completed"):
        #     ref._on_completed(_cleanup_dispatch_state)

        if msg_id:
            self.queue.ack(msg_id)

    def process_completed_steps(self) -> list[TaskCompletion]:
        """Polls active Ray tasks, retrieves results, and executes DB state transitions."""
        if not self.active_tasks:
            return []

        # Check which Ray worker tasks have completed (non-blocking)
        ready_refs, _ = ray.wait(
            list(self.active_tasks.values()),
            num_returns=len(self.active_tasks),
            timeout=0.0,
        )

        completed: list[TaskCompletion] = []
        for ref in ready_refs:
            run_id = self._ref_to_run_id.pop(ref, None)
            if not run_id:
                continue

            # Remove from active map immediately
            self.active_tasks.pop(run_id, None)

            try:
                # 1. Fetch the returned task dictionary from the worker
                result: TaskResult = ray.get(ref)
                metadata = result.metadata

                # Handle cases where the worker crashed before metadata was loaded
                if not metadata:
                    LOG.error(
                        f"Worker process failed during bootstrap for run {run_id}. Forcing failure."
                    )
                    # Reconstruct a generic Task to trigger the FailedOutcome handler
                    fallback_ref = TaskRef(
                        step_id=START_STEP_ID,
                        status=ExecutionStatus.RUNNING,
                        identity=TaskIdentity(
                            job_id="unknown_job",
                            dataset_id="unknown_dataset",
                            partition_date="unknown_date",
                            run_id=run_id,
                        ),
                    )
                    task = Task(
                        task_ref=fallback_ref,
                        worker_id="driver-reconciler",
                        exec_ctx=self.exec_ctx,
                    )
                    workspace, resolution = self._conclude_outcome(task, result=result)
                    completed.append(
                        TaskCompletion(task=task, workspace=workspace, signal=resolution.signal)
                    )
                    continue

                # Reconstruct the Task instance for the outcome handlers
                task_ref = metadata.to_ref()
                task = Task(
                    task_ref=task_ref,
                    worker_id="driver-reconciler",
                    exec_ctx=self.exec_ctx,
                )

                # 3. Process the outcome on the driver side (writes DB telemetry & re-queues)
                if result.success:
                    workspace, resolution = self._conclude_outcome(task, result=result)
                else:
                    workspace, resolution = self._conclude_outcome(task, result=result)

                completed.append(
                    TaskCompletion(task=task, workspace=workspace, signal=resolution.signal)
                )

            except Exception:
                LOG.exception(
                    f"Task dropped after outcome apply failure — manual reconciliation required: run_id={run_id}"
                )

        return completed

    def _conclude_outcome(
        self,
        task: Task,
        result: TaskResult,
        workspace: TaskWorkspace | None = None,
    ) -> tuple[TaskWorkspace, OutcomeResolution]:
        """Finalizes a activity execution and calculates the next state."""
        if workspace is None:
            workspace = TaskWorkspace(
                identity=task.task_ref.identity,
                exec_ctx=self.exec_ctx,
            )
        exc_ctx: ExceptionContext | None = ExceptionContext.from_result(result)

        try:
            # if result is not None and not result.success:
            match exc_ctx:
                case None:
                    # Success Evaluations (Non-exceptional)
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
                    resolution = QuarantineOutcome().evaluate(
                        task,
                        workspace,
                        exc_ctx=exc_ctx,
                    )
                case ExceptionContext(type=RollbackRequired.__name__):
                    old_key = task.task_ref.build(status=ExecutionStatus.RUNNING)
                    cached_metadata = self.cache.get(old_key)
                    resolution = RollbackOutcome().evaluate(
                        task, workspace, exc_ctx, cached_metadata
                    )
                case (
                    ExceptionContext(type=OutOfDiskSpace.__name__)
                    | ExceptionContext(type=ServiceUnavailable.__name__)
                ):
                    resolution = BlockedOutcome().evaluate(task, workspace, exc_ctx)
                case _ if is_retryable(workspace, exc_ctx=exc_ctx, policy=self.exec_ctx.app.retry):
                    resolution = RetryOutcome(self.exec_ctx.app.retry).evaluate(
                        task, workspace, exc_ctx
                    )
                case _:
                    resolution = FailedOutcome().evaluate(task, workspace, exc_ctx)
        except Exception as exc:
            LOG.exception(
                f"Outcome resolution crashed for run {task.run_id}; falling back to FAILED"
            )
            resolution = FailedOutcome().evaluate(
                task,
                workspace,
                ExceptionContext(
                    type="OutcomeResolutionError",
                    message=f"{type(exc).__name__}: {exc}",
                    traceback=traceback.format_exc(),
                ),
            )

        self._apply_outcome_resolution(task, workspace, resolution)
        return workspace, resolution

    def _apply_outcome_resolution(
        self, task: Task, workspace: TaskWorkspace, resolution: OutcomeResolution
    ) -> None:
        """Applies state changes, cache rotation, and queueing based on OutcomeResolution."""
        old_key = task.task_ref.build(status=ExecutionStatus.RUNNING)
        metadata = self.cache.get(old_key)

        if resolution.release_dataset_lock:
            self.timeout.release_dataset_cache(task.run_id, task.dataset_id)

        if resolution.release_cache:
            self.cache.pop(old_key, None)
            return

        if not metadata:
            LOG.error(f"Failed to find hot-cache metadata for task run: {task.run_id}")
            return

        overrides: dict[str, Any] = {}
        overrides["blocked_by"] = resolution.blocked_by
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

    def recover_zombie_tasks(self) -> None:
        """Reclaims tasks in RUNNING state without active Ray workers.

        Notes:
        - By running this in the maintenance loop, the orchestrator
        self-heals from worker SIGKILLs without requiring manual
        intervention.
        """
        recovered = self.maintenance_policy.run(
            self.cache, self.lock, self.active_tasks, self.exec_ctx
        )
        if recovered:
            for meta in recovered:
                self.queue.push(meta)
                LOG.info(f"Re-queued recovered zombie task: {meta.run_id}")

    def resume_task(self, run_id: str, from_step: str | None = None) -> bool:
        """Delegates targeted task recovery to the maintenance policy."""
        return self.maintenance_policy.resume(
            cache=self.cache,
            lock=self.lock,
            run_id=run_id,
            from_step=from_step,
        )

    def _service_has_recovered(self, metadata: TaskMetadata) -> bool:
        """True when the source this task is blocked on can be read again."""
        svc_name = metadata.blocked_by
        if not svc_name:
            return True
        if svc_name == "DISK_PRESSURE":
            return not self.system.is_disk_blocked()

        config = metadata.current_step.config
        target = getattr(config, "resource", None)
        key = f"{svc_name}:{target or ''}"

        now = time.monotonic()
        if now < self._next_probe_at.get(key, 0.0):
            return False

        try:
            conn_config = getattr(config, "connection", None)
            if not conn_config:
                LOG.warning(f"No connection config to probe {svc_name}")
            elif ServiceFactory.get(role=None, **conn_config).probe(target=target):
                self.service_breakers.reset_breaker(svc_name)
                return True
        except Exception as e:
            LOG.warning(f"Probe error for {svc_name}: {e}")

        self._next_probe_at[key] = now + PROBE_RETRY_SECS  # only failures are throttled
        return False
