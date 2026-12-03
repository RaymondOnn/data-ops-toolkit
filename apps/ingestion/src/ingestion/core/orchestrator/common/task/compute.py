"""Compute resource management for Ray-based task execution.

Manages resource allocation, workload costing, and worker spawning with
adaptive backpressure based on system health.
"""

import sys
from enum import StrEnum

import msgspec
import psutil
import ray
import ray.util.state
from loguru import logger

from ingestion.core.activities.types import ActivityType
from ingestion.core.contexts import RayMode
from ingestion.core.contexts.execution import ExecutionContext
from ingestion.services.health.system import DISK_THRESHOLD_CRITICAL, SystemMonitor
from ingestion.services.health.system.types import DegradedState

LOG = logger

# Resource mapping between logical and Ray names
RAY_RESOURCE_NAMES = {"CPU": "CPU", "IO": "IO", "MEM": "memory"}


class WorkloadClass(StrEnum):
    """Classification of workload types for resource costing."""

    DEFAULT = "default"
    CPU_INTENSIVE = "cpu"
    IO_INTENSIVE = "io"


# Resource costs per workload class (CPU cores, IO slots, Memory GB)
WORKLOAD_COSTS = {
    WorkloadClass.DEFAULT: {"CPU": 0.2, "IO": 0.1, "MEM": 0.5},
    WorkloadClass.CPU_INTENSIVE: {"CPU": 1.0, "IO": 0.2, "MEM": 2.0},
    WorkloadClass.IO_INTENSIVE: {"CPU": 0.2, "IO": 1.0, "MEM": 1.0},
}

# Map pipeline stages to workload classes
STAGE_WORKLOAD_MAP = {
    ActivityType.START: WorkloadClass.DEFAULT,
    ActivityType.EXTRACT: WorkloadClass.IO_INTENSIVE,  # Network I/O heavy
    ActivityType.TRANSFORM: WorkloadClass.CPU_INTENSIVE,  # Computation heavy
    ActivityType.WRITE: WorkloadClass.IO_INTENSIVE,
    ActivityType.PUBLISH: WorkloadClass.IO_INTENSIVE,
}


class Compute:
    """Manages Ray cluster resources and worker scheduling."""

    def __init__(self, exec_ctx: ExecutionContext):
        """Initializes the compute manager and provisions Ray resources.

        Args:
            exec_ctx: The global execution context.

        """
        self.exec_ctx = exec_ctx
        self._resource_limits = self._get_resource_limits()

        self._init_ray_cluster()
        self._purge_orphaned_tasks()

    @property
    def available_resources(self) -> dict[str, float]:
        return ray.cluster_resources() if ray.is_initialized() else {}

    @staticmethod
    def calculate_resource_limits(
        cpu_ratio: float = 0.8,
        memory_ratio: float = 0.7,
    ) -> tuple[int, int, int]:
        """Calculate logical resource limits based on physical hardware.

        Args:
            cpu_ratio: Percentage of physical cores to use (0.0 to 1.0)
            memory_ratio: Percentage of RAM to use (0.0 to 1.0)

        Returns:
            Tuple of (cpu_cores, io_slots, memory_gb)
        """
        physical_cores = psutil.cpu_count(logical=False) or 2
        logical_cores = max(1, int(physical_cores * cpu_ratio))

        # IO slots = cores * 5 (one IO slot can handle multiple concurrent operations)
        io_slots = logical_cores * 5

        total_memory_bytes = psutil.virtual_memory().total
        memory_gb = int((total_memory_bytes / (1024**3)) * memory_ratio)

        return logical_cores, io_slots, memory_gb

    def _get_resource_limits(self) -> dict[str, int]:
        """Calculates and returns the logical resource limits based on hardware.

        Returns:
            dict[str, int]: A dictionary mapping resource names (CPU, IO, MEM)
                to their calculated integer limits.

        Notes:
        - Dynamic resource limits based on physical hardware allows for flexible
        adaptation to different deployment environments without requiring
        manual configuration changes.
        """
        cores, io_slots, memory_gb = self.calculate_resource_limits()
        return {"CPU": cores, "IO": io_slots, "MEM": memory_gb}

    def _init_ray_cluster(self) -> None:
        """Initialize Ray cluster with custom resources."""
        LOG.trace(
            "[DISPATCH] ray init start",
            mode=self.exec_ctx.ray_mode,
            resources=self._resource_limits,
        )
        ray_mode = self.exec_ctx.ray_mode
        address = getattr(self.exec_ctx, "ray_address", None)

        # Local mode cannot use custom address
        if address:
            ray_mode = RayMode.CLUSTER

        LOG.info(f"Initializing Ray (mode={ray_mode})...")

        if not ray.is_initialized():
            # Calculate 50% of Ray's allocated memory (which is in GB) for the object store
            ray_mem_bytes = self._resource_limits["MEM"] * (1024**3)
            target_object_store_size = int(ray_mem_bytes * 0.50)

            if sys.platform == "darwin":
                mac_limit = 2 * (1024**3)  # 2.0 GiB
                target_object_store_size = min(target_object_store_size, mac_limit)

            ctx = ray.init(
                address=address,
                ignore_reinit_error=True,
                local_mode=(ray_mode == RayMode.LOCAL),
                include_dashboard=True,
                dashboard_host="0.0.0.0",
                dashboard_port=8265,
                namespace="ingestion",
                num_cpus=self._resource_limits["CPU"],
                runtime_env={"working_dir": ".", "excludes": ["**/.git", ".venv"]},
                _memory=ray_mem_bytes,
                object_store_memory=target_object_store_size,
                resources={"IO": self._resource_limits["IO"]},
            )
            dashboard_url = ctx.dashboard_url if ray_mode != RayMode.LOCAL else "localhost:8265"
        else:
            dashboard_url = ray.get_runtime_context().dashboard_url

        resources = self.available_resources
        LOG.info(
            f"Ray initialized | CPUs: {resources.get('CPU', 0)} | "
            f"Memory: {resources.get('memory', 0) / (1024**3):.1f}GB | "
            f"Dashboard: http://{dashboard_url}"
        )
        LOG.trace(
            "[DISPATCH] ray init success",
            dashboard_url=dashboard_url,
            resources=resources,
        )

    def _get_workload_cost(self, activity_type: ActivityType) -> dict[str, float]:
        """Retrieves the estimated resource cost for a given pipeline activity type.

        Args:
            activity_type: The pipeline activity type (e.g., EXTRACT, TRANSFORM).

        Returns:
            dict[str, float]: A dictionary mapping resource types (CPU, IO, MEM)
                to their estimated cost for the given activity type.

        Decision: Workload-Driven Costing.
        Different stages have different resource profiles. By assigning
        workload classes, we can more accurately model the resource demands
        of each activity type, leading to better scheduling decisions.
        """
        workload = STAGE_WORKLOAD_MAP.get(activity_type, WorkloadClass.DEFAULT)
        return WORKLOAD_COSTS[workload]

    def has_capacity(self, activity: ActivityType) -> bool:
        """Check if enough resources are available to spawn a worker."""
        # 1. Leverage system.py to detect host degradation, critical state, or blockages
        # Eliminates the duplicate psutil checks and local threshold variables!
        health_report = SystemMonitor.force_refresh()
        if health_report:
            state = health_report.state
            # The tick that arms the disk cooldown is reported as Degraded, and the
            # Blocked(DISK_COOLDOWN) state only appears on the next tick. Treat
            # critical-disk Degraded as blocked so there's no one-tick dispatch gap.
            disk_critical = (
                isinstance(state, DegradedState) and state.disk_usage_pct >= DISK_THRESHOLD_CRITICAL
            )
            if not state.can_dispatch or disk_critical:
                LOG.warning(f"Backpressure engaged: {health_report.message()}")
                return False

        # 2. Proceed with Ray scheduling checks if cluster is active
        if self.exec_ctx.ray_mode == RayMode.LOCAL:
            return True

        if not ray.is_initialized():
            return False

        available = self.available_resources
        cost = self._get_workload_cost(activity)

        for resource_type, cost_amt in cost.items():
            ray_resource = RAY_RESOURCE_NAMES.get(resource_type, resource_type)
            if not resource_type:
                continue

            if available.get(ray_resource, 0) < cost_amt:
                LOG.trace(f"Insufficient cluster resource: {resource_type} (Required: {cost_amt})")
                return False

        return True

    def _purge_orphaned_tasks(self) -> None:
        """Terminates any orphaned Ray tasks left over from previous runs.

        Notes:
        - During startup, the Compute manager actively scans for and cancels
        any Ray tasks that might have been left running by a crashed or
        improperly shut down orchestrator. This prevents 'ghost' tasks
        from consuming resources or interfering with new runs.
        - Only target tasks whose names start with a known pipeline actvity
        label, avoiding the accidental termination of unrelated Ray actors.
        """
        try:
            if not ray.is_initialized():
                return

            all_tasks = ray.util.state.list_tasks(filters=[("state", "=", "RUNNING")])
            stage_labels = {s.value for s in ActivityType}
            purged = 0

            for task in all_tasks:
                # Safely convert Pydantic dataclass/dict representation to a standard dict
                task_dict = msgspec.to_builtins(task) if not isinstance(task, dict) else task

                name = task_dict.get("name") or ""
                if name and "_" in name and name.split("_")[0] in stage_labels:
                    ray.cancel(task_dict["task_id"], force=True)
                    purged += 1

            if purged > 0:
                LOG.info(f"Purged {purged} orphaned Ray tasks")
        except Exception as e:
            LOG.debug(f"Orphan purge skipped: {e}")
