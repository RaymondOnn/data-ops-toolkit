"""Unit tests for Orchestrator task reconciliation and lifecycle coordination."""

from unittest.mock import MagicMock

import pytest
from ingestion.core.models.task import TaskSignal
from ingestion.core.orchestrator.common.orchestrator import Orchestrator
from ingestion.core.orchestrator.common.task.types import TaskCompletion


class TestOrchestratorReconciliation:
    """Tests for direct task reconciliation in Orchestrator."""

    @pytest.fixture
    def mock_components(self):
        """Set up mocked orchestrator components."""
        builder = MagicMock()
        exec_ctx = MagicMock()
        builder.build_execution_context.return_value = exec_ctx
        exec_ctx.app.workspace_dir = MagicMock()
        exec_ctx.app.secret_provider = {}

        state_hub = MagicMock()
        task_manager = MagicMock()
        janitor = MagicMock()

        orchestrator = Orchestrator(
            builder=builder,
            state_hub=state_hub,
            task_manager=task_manager,
            janitor=janitor,
        )
        return orchestrator, state_hub, task_manager, janitor

    def test_reconcile_tasks_handles_done_signal(self, mock_components):
        """
        GIVEN a completed task with a DONE signal.
        WHEN reconcile_tasks executes.
        THEN the orchestrator syncs state and cleans up the task.
        """
        orchestrator, state_hub, task_manager, janitor = mock_components

        task = MagicMock()
        task.run_id = "run_123"
        workspace = MagicMock()
        workspace.path = "/tmp/workspace/active/run_123"

        completion = TaskCompletion(task=task, workspace=workspace, signal=TaskSignal.DONE)
        task_manager.process_completed_steps.return_value = [completion]

        orchestrator.reconcile_tasks()

        state_hub.sync_manifest.assert_called_once_with(workspace.path, deep_sync=True)
        janitor.cleanup_task.assert_called_once_with(task)

    def test_reconcile_tasks_handles_sync_signal(self, mock_components):
        """
        GIVEN a progressing task with a SYNC signal.
        WHEN reconcile_tasks executes.
        THEN the orchestrator performs a shallow manifest sync.
        """
        orchestrator, state_hub, task_manager, janitor = mock_components

        task = MagicMock()
        task.run_id = "run_456"
        workspace = MagicMock()
        workspace.path = "/tmp/workspace/active/run_456"

        completion = TaskCompletion(task=task, workspace=workspace, signal=TaskSignal.SYNC)
        task_manager.process_completed_steps.return_value = [completion]

        orchestrator.reconcile_tasks()

        state_hub.sync_manifest.assert_called_once_with(
            workspace.path, deep_sync=False, metadata=None
        )
        janitor.cleanup_task.assert_not_called()

    def test_submit_tasks_reconciles_and_dispatches(self, mock_components):
        """
        GIVEN an orchestrator with pending and completed work.
        WHEN submit_tasks runs.
        THEN the orchestrator reconciles completed tasks and dispatches pending work.
        """
        orchestrator, state_hub, task_manager, janitor = mock_components
        task_manager.process_completed_steps.return_value = []

        orchestrator.submit_tasks()

        task_manager.process_completed_steps.assert_called_once()
        task_manager.dispatch.assert_called_once()
