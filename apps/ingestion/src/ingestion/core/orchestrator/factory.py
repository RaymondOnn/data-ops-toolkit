from ingestion.core.contexts import ExecutionContext, TaskContextBuilder
from ingestion.core.orchestrator.common import (
    Janitor,
    Orchestrator,
    StateHub,
    TaskCache,
    TaskManager,
)
from ingestion.core.orchestrator.common.task.timeout import TimeoutMonitor
from ingestion.services.connectors.factory import ServiceFactory
from ingestion.services.metastore.base import Metastore
from ingestion.utils.constants import CACHE_TASK_NAMESPACE

from .modes import DaemonRuntime, TriggerRuntime


def assemble_runtime(
    exec_ctx: ExecutionContext, builder: TaskContextBuilder
) -> DaemonRuntime | TriggerRuntime:
    """
    Assembles the Orchestrator components for testing or advanced use cases.
    This allows for manual wiring of dependencies and is not intended for general use.
    """
    exec_ctx.provider_config = builder.app_settings.get("secret_provider") or {}
    ServiceFactory.get_provider(exec_ctx.provider_config)
    metastore_tables = exec_ctx.metastore()
    metastore = Metastore(**exec_ctx.metadata_db_config)

    # 1. Build common baseline infrastructure
    timeout_monitor = TimeoutMonitor(exec_history=metastore_tables.history)
    base_state_store = StateHub(exec_ctx=exec_ctx, metastore=metastore)
    task_cache = TaskCache(
        cache_config=exec_ctx.cache_config,
        prefix=f"{CACHE_TASK_NAMESPACE}:",
        state_hub=base_state_store,
    )

    if exec_ctx.always_on:
        from .modes.daemon import (
            # CommandProcessor,
            DaemonJanitor,
            DaemonRuntime,
            DaemonState,
            DenyDuplicateAdmission,
            ProactiveMaintenance,
            TriggerManager,
        )

        # 2. Build Daemon-specific variations
        triggers = TriggerManager(exec_ctx)
        daemon_state_store = DaemonState(hub=base_state_store, exec_ctx=exec_ctx)
        task_manager = TaskManager(
            exec_ctx,
            cache=task_cache,
            timeout_monitor=timeout_monitor,
            admission_policy=DenyDuplicateAdmission(),
            maintenance_policy=ProactiveMaintenance(),
        )
        base_janitor = Janitor(
            exec_ctx=exec_ctx,
            enqueue_fn=task_manager.enqueue,
            active_tasks_fn=lambda: task_manager.active_tasks,
        )
        daemon_janitor = DaemonJanitor(janitor=base_janitor)
        # commands = CommandProcessor(
        #     exec_ctx,
        #     janitor=daemon_janitor,
        #     state_store=daemon_state_store,
        # )

        # 3. Assemble the core engine Facade
        orchestrator = Orchestrator(
            builder=builder,
            state_hub=base_state_store,
            task_manager=task_manager,
            janitor=base_janitor,
        )

        # 4. Wrap it in the Daemon process shell and return it
        return DaemonRuntime(
            orchestrator=orchestrator,
            state=daemon_state_store,
            janitor=daemon_janitor,
            # command_processor=commands,
            trigger_manager=triggers,
        )

    from .modes.trigger import NoOpMaintenance, OverwriteAdmission, TriggerRuntime

    # 2. Build Transient/Trigger-specific variations
    task_manager = TaskManager(
        exec_ctx,
        cache=task_cache,
        timeout_monitor=timeout_monitor,
        admission_policy=OverwriteAdmission(),
        maintenance_policy=NoOpMaintenance(),
        # policy=EvictDuplicatePolicy()
    )
    base_janitor = Janitor(
        exec_ctx=exec_ctx,
        enqueue_fn=task_manager.enqueue,
        active_tasks_fn=lambda: task_manager.active_tasks,
    )

    # 3. Assemble the core engine Facade
    orchestrator = Orchestrator(
        builder=builder,
        task_manager=task_manager,
        state_hub=base_state_store,
        janitor=base_janitor,
    )

    # 4. Wrap it in the transient run-to-completion shell and return it
    return TriggerRuntime(exec_ctx=exec_ctx, orchestrator=orchestrator)
