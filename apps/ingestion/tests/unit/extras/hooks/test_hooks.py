"""Tests for the pipeline hooks execution state machine.

Follows the GIVEN-WHEN-THEN test documentation standard in GEMINI.md.
"""

from unittest.mock import MagicMock

import pytest
from ingestion.extras.hooks.runner import HookRunner
from ingestion.extras.hooks.types import (
    ActivityHooks,
    FailHook,
    HookAction,
    HookExecutionState,
    HookFailed,
    HookOnFailure,
    HookPending,
    HookRunning,
    HookSkipped,
    HookSuccess,
    HookType,
    SkipHook,
    StartHook,
    SucceedHook,
    transition_hook,
)

# -----------------------------------------------------------------------------
# Unit Tests for Hook State Transitions
# -----------------------------------------------------------------------------


def test_hook_pending_initialization() -> None:
    """GIVEN a hook identifier.
    WHEN initialized as HookPending.
    THEN properties return pending status and success is False.
    """
    state = HookPending(id="check_db")
    assert state.id == "check_db"
    assert state.status == "pending"
    assert state.is_success is False
    assert state.result is None


def test_hook_transition_pending_to_running() -> None:
    """GIVEN a HookPending state.
    WHEN a StartHook event occurs.
    THEN the state transitions to HookRunning with recorded start time.
    """
    state = HookPending(id="backup_s3")
    event = StartHook(started_at=100.5)

    next_state = transition_hook(state, event)

    assert isinstance(next_state, HookRunning)
    assert next_state.id == "backup_s3"
    assert next_state.started_at == 100.5
    assert next_state.status == "running"
    assert next_state.is_success is False


def test_hook_transition_pending_to_skipped() -> None:
    """GIVEN a HookPending state.
    WHEN a SkipHook event occurs.
    THEN the state transitions to HookSkipped with the skipped condition.
    """
    state = HookPending(id="optional_cleanup")
    event = SkipHook(condition="env == 'prod'")

    next_state = transition_hook(state, event)

    assert isinstance(next_state, HookSkipped)
    assert next_state.id == "optional_cleanup"
    assert next_state.condition == "env == 'prod'"
    assert next_state.status == "skipped"
    assert next_state.is_success is False


def test_hook_transition_running_to_success() -> None:
    """GIVEN a HookRunning state.
    WHEN a SucceedHook event occurs.
    THEN the state transitions to HookSuccess with result and duration.
    """
    state = HookRunning(id="fetch_api", started_at=10.0)
    event = SucceedHook(result={"status": 200, "rows": 42}, duration_secs=1.5)

    next_state = transition_hook(state, event)

    assert isinstance(next_state, HookSuccess)
    assert next_state.id == "fetch_api"
    assert next_state.result == {"status": 200, "rows": 42}
    assert next_state.duration_secs == 1.5
    assert next_state.status == "success"
    assert next_state.is_success is True


def test_hook_transition_running_to_failed() -> None:
    """GIVEN a HookRunning state.
    WHEN a FailHook event occurs.
    THEN the state transitions to HookFailed with error details.
    """
    state = HookRunning(id="query_warehouse", started_at=20.0)
    event = FailHook(
        error="Connection refused",
        error_type="ConnectionError",
        duration_secs=0.8,
    )

    next_state = transition_hook(state, event)

    assert isinstance(next_state, HookFailed)
    assert next_state.id == "query_warehouse"
    assert next_state.error == "Connection refused"
    assert next_state.error_type == "ConnectionError"
    assert next_state.duration_secs == 0.8
    assert next_state.status == "failed"
    assert next_state.is_success is False


@pytest.mark.parametrize(
    "terminal_state",
    [
        HookSuccess(id="h1", result=None, duration_secs=0.1),
        HookFailed(id="h2", error="boom", error_type="RuntimeError", duration_secs=0.1),
        HookSkipped(id="h3", condition="false"),
    ],
)
def test_hook_terminal_state_rejects_transition(
    terminal_state: HookExecutionState,
) -> None:
    """GIVEN a terminal hook state.
    WHEN any new transition event is delivered.
    THEN the system raises ValueError to prevent illegal mutations.
    """
    with pytest.raises(ValueError, match="Terminal hook state"):
        transition_hook(terminal_state, StartHook(started_at=50.0))


def test_hook_dict_and_attribute_access_compatibility() -> None:
    """GIVEN any HookExecutionState.
    WHEN accessing fields via dot notation or dictionary key notation.
    THEN both access methods return identical values.
    """
    success_state = HookSuccess(id="test_hook", result="data_payload", duration_secs=0.5)

    # Dot notation
    assert success_state.id == "test_hook"
    assert success_state.status == "success"
    assert success_state.result == "data_payload"
    assert success_state.duration_secs == 0.5
    assert success_state.is_success is True

    # Dict subscript notation
    assert success_state["id"] == "test_hook"
    assert success_state["status"] == "success"
    assert success_state["result"] == "data_payload"
    assert success_state["duration_secs"] == 0.5

    # Missing key raises KeyError
    with pytest.raises(KeyError):
        _ = success_state["nonexistent_field"]


# -----------------------------------------------------------------------------
# Integration / Runner Tests
# -----------------------------------------------------------------------------


def test_hook_runner_state_map_recording() -> None:
    """GIVEN a HookRunner and actions with success, skipped, and failure policies.
    WHEN the runner processes all hooks.
    THEN the state_map contains explicit HookExecutionState instances for every hook.
    """
    # Arrange
    mock_activity_ctx = MagicMock()
    mock_activity_ctx.partition_date = "2026-01-01"
    mock_activity_ctx.run_id = "run-101"
    mock_activity_ctx.job_id = "test_job"
    mock_activity_ctx.dataset_id = "test_ds"
    mock_activity_ctx.workspace_dir = "/tmp/workspace"
    mock_activity_ctx.task_context = MagicMock()

    mock_workspace = MagicMock()
    mock_manifest = MagicMock()

    runner = HookRunner(
        ctx=mock_activity_ctx,
        workspace=mock_workspace,
        manifest=mock_manifest,
    )

    action_success = HookAction(id="hook_1", type=HookType.STORE, key="k1", value="v1")
    action_skipped = HookAction(
        id="hook_2",
        type=HookType.STORE,
        if_="1 == 2",  # evaluates False
        key="k2",
        value="v2",
    )
    action_warn = HookAction(
        id="hook_3",
        type=HookType.SCRIPT,
        command="invalid_cmd_xyz",
        on_failure=HookOnFailure.WARN,
    )

    mock_step = MagicMock()
    mock_step.id = "step_extract"
    mock_step.hooks = ActivityHooks(pre=[action_success, action_skipped, action_warn])

    # Act
    runner.run_hooks(mock_step, phase="pre")

    # Assert
    assert "hook_1" in runner.state_map
    assert isinstance(runner.state_map["hook_1"], HookSuccess)
    assert runner.state_map["hook_1"].status == "success"
    assert runner.state_map["hook_1"].is_success is True

    assert "hook_2" in runner.state_map
    assert isinstance(runner.state_map["hook_2"], HookSkipped)
    assert runner.state_map["hook_2"].status == "skipped"
    assert runner.state_map["hook_2"].is_success is False

    assert "hook_3" in runner.state_map
    assert isinstance(runner.state_map["hook_3"], HookFailed)
    assert runner.state_map["hook_3"].status == "failed"
    assert runner.state_map["hook_3"].is_success is False
