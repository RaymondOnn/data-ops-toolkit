import time

import ray
from filelock import FileLock
from loguru import logger

from ingestion.core.activities.models import WriteMode
from ingestion.core.activities.types import ActivityType
from ingestion.core.contexts import ExecutionContext
from ingestion.core.models.task import ExecutionStatus
from ingestion.core.models.task.types import TaskRef
from ingestion.core.orchestrator.common.cache import TaskCache
from ingestion.core.orchestrator.common.task.compute import Compute
from ingestion.core.orchestrator.common.task.executor import process_stage_task
from ingestion.core.orchestrator.common.task.flow import TaskFlow
from ingestion.core.orchestrator.common.task.queue import TaskQueue
from ingestion.core.orchestrator.common.task.readiness import ReadinessChecker
from ingestion.core.orchestrator.common.task.recovery import (
    StartupRecovery,
    StartupReport,
)
from ingestion.core.orchestrator.common.task.timeout import TimeoutMonitor
from ingestion.core.orchestrator.common.task.types import TaskMetadata, TaskTransition
from ingestion.core.orchestrator.contracts.policies import (
    AdmissionPolicy,
    MaintenancePolicy,
)
from ingestion.services.health import SystemMonitor
from ingestion.services.health.service.breakers import configure_service_breakers
from ingestion.utils.common import short_hash
from ingestion.utils.dates import end_of_day_timestamp

LOG = logger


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
            cache: Hot cache holding task metadata, keyed by status.
            timeout_monitor: Tracks schedule-to-start and dataset-level timeouts.
            admission_policy: Logic for task queuing and deduplication.
            maintenance_policy: Logic for zombie detection and cleanup.

        Raises:
            TypeError: If the ExecutionContext is not serializable for Ray.
        """
        self.exec_ctx = exec_ctx
        self.cache = cache
        self.timeout = timeout_monitor
        self.admission_policy = admission_policy
        self.maintenance_policy = maintenance_policy

        # Decentralized: TaskManager owns the active and data zones
        self.exec_ctx.workspace.active_path.mkdir(parents=True, exist_ok=True)
        self.exec_ctx.workspace.data_path.mkdir(parents=True, exist_ok=True)

        # 2. Start the Global Registry (Diskcache)
        # This ensures the shared cache path exists for all Ray workers
        self.service_breakers = configure_service_breakers(
            snapshot_dir=self.exec_ctx.workspace.health_path
        )
        self.queue = TaskQueue(self.exec_ctx.app.task_queue)
        self.system = SystemMonitor(self.exec_ctx.app.workspace_dir)
        self.readiness = ReadinessChecker(
            system=self.system,
            timeout=self.timeout,
            service_breakers=self.service_breakers,
        )

        self.lock = FileLock(self.exec_ctx.workspace.lock_file)
        self._compute: Compute | None = None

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

        self._taskflow = TaskFlow(
            exec_ctx=self.exec_ctx,
            cache=self.cache,
            queue=self.queue,
            timeout=self.timeout,
            active_tasks=self._active_tasks,
        )
        self._recovery = StartupRecovery(
            queue=self.queue,
            cache=self.cache,
            lock=self.lock,
            timeout=self.timeout,
            active_tasks=self._active_tasks,
        )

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

    def startup(self, clear_queue: bool = False, reclaim_in_flight: bool = False) -> StartupReport:
        """Declares persisted work and reconciles queue vs. cache before dispatching.

        Call once after construction and before the dispatch loop. Kept out of
        __init__ so building a TaskManager stays side-effect free.

        Args:
            clear_queue: Discard pending work instead of resuming it.
            reclaim_in_flight: Recover DISPATCHED/RUNNING tasks immediately instead
                of waiting for the zombie sweep. Pass True only from a runtime that
                is the sole driver of this cache.
        """
        return self._recovery.run(clear_queue=clear_queue, reclaim_in_flight=reclaim_in_flight)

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

            if not self.readiness.is_ready(metadata, now_ts):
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

    def _dispatch_task(self, task_meta: TaskMetadata, msg_id) -> None:
        """Dispatch a single task to a worker."""

        LOG.trace(
            "[DISPATCH] attempting",
            run_id=task_meta.run_id,
            step=task_meta.current_step_id,
        )

        # The backoff (if any) has elapsed; don't carry it into the in-flight record.
        task_meta.next_attempt_ts = None

        # Update the registry / cache with the UPDATED metadata
        with self.lock:
            new_key = self.cache.transition_state(task_meta, next_status=ExecutionStatus.DISPATCHED)

        # Submit to ray cluster
        ref = process_stage_task.remote(
            f"{task_meta.current_step_id}_{short_hash(8)}",
            self.exec_ctx,
            task_meta.generate_cache_key(),
        )
        self.active_tasks[task_meta.run_id] = ref
        LOG.success("Dispatching task", run_id=task_meta.run_id)
        LOG.trace(
            "[DISPATCH] spawn succeeded",
            run_id=task_meta.run_id,
            ref=str(ref),
            new_key=new_key,
        )

        # Acknowledge and clear the message from the queue immediately
        if msg_id:
            self.queue.ack(msg_id)

    def process_completed_steps(self) -> list[TaskTransition]:
        """Polls active Ray tasks, retrieves results, and executes state transitions."""
        return self._taskflow.advance()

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
