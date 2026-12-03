"""Tests for DatasetState (PopulatedData vs EmptyConfirmed) and stage bypass logic (Item 4).

Follows the GIVEN-WHEN-THEN test documentation standard in GEMINI.md.
"""

from typing import Any
from unittest.mock import MagicMock

import pytest
from ingestion.core.activities.contracts.activity import Activity
from ingestion.core.activities.publish.stage import PublishActivity
from ingestion.core.activities.transform.stage import TransformActivity
from ingestion.core.activities.types import (
    EmptyConfirmed,
    PopulatedData,
)
from ingestion.core.activities.write.stage import WriteActivity
from ingestion.core.models.task import ExecutionStatus, TaskManifest
from ingestion.utils.exceptions import RollbackRequired


class ConcreteStage(Activity):
    """Concrete subclass for testing Activity methods."""

    def __init__(self, step_id: str = "extract") -> None:
        self.step_id = step_id

    def _execute(self, ctx: Any, workspace: Any, manifest: Any) -> Any:
        return None


def test_validate_row_count_positive_rows() -> None:
    """GIVEN a task manifest and positive extracted row count.
    WHEN validate_row_count evaluates.
    THEN it transitions to PopulatedData and is_empty_result_set is False.
    """
    manifest = TaskManifest(
        job_id="job_1",
        run_id="run_1",
        dataset_id="orders",
        current_step_id="extract",
        status=ExecutionStatus.RUNNING,
    )
    stage = ConcreteStage(step_id="extract")

    state = stage.validate_row_count(manifest, row_count=500)

    assert isinstance(state, PopulatedData)
    assert state.row_count == 500
    assert state.is_empty is False
    assert bool(state) is False
    assert manifest.is_empty_result_set is False


def test_validate_row_count_first_attempt_zero_rows_triggers_rollback() -> None:
    """GIVEN 0 rows extracted and no previous rollback in rollback_stack.
    WHEN validate_row_count evaluates.
    THEN RollbackRequired exception is raised to trigger verification re-attempt.
    """
    manifest = TaskManifest(
        job_id="job_2",
        run_id="run_2",
        dataset_id="orders",
        current_step_id="extract",
        status=ExecutionStatus.RUNNING,
        rollback_stack=[],
    )
    stage = ConcreteStage(step_id="extract")

    with pytest.raises(RollbackRequired) as exc_info:
        stage.validate_row_count(manifest, row_count=0)

    assert exc_info.value.target_step_id == "extract"
    assert "re-attempt" in exc_info.value.message


def test_validate_row_count_reattempt_confirms_empty() -> None:
    """GIVEN 0 rows extracted and a previous rollback recorded for the target step.
    WHEN validate_row_count evaluates.
    THEN it transitions to EmptyConfirmed and sets is_empty_result_set to True.
    """
    manifest = TaskManifest(
        job_id="job_3",
        run_id="run_3",
        dataset_id="orders",
        current_step_id="extract",
        status=ExecutionStatus.RUNNING,
        rollback_stack=["extract"],  # Already rolled back once
    )
    stage = ConcreteStage(step_id="extract")

    state = stage.validate_row_count(manifest, row_count=0)

    assert isinstance(state, EmptyConfirmed)
    assert state.target_step == "extract"
    assert state.is_empty is True
    assert bool(state) is True
    assert manifest.is_empty_result_set is True


def test_transform_stage_bypasses_on_empty_confirmed() -> None:
    """GIVEN a task manifest in EmptyConfirmed state.
    WHEN TransformActivity._execute runs.
    THEN it returns a 0-row payload immediately without processing.
    """
    manifest = TaskManifest(
        job_id="job_4",
        run_id="run_4",
        dataset_id="orders",
        current_step_id="transform",
        status=ExecutionStatus.RUNNING,
        dataset_state=EmptyConfirmed(target_step="extract"),
        is_empty_result_set=True,
    )

    stage = TransformActivity(step=MagicMock(stage="transform", config=None))
    mock_ctx = MagicMock()
    mock_ctx.step_id = "transform"
    mock_workspace = MagicMock()

    result = stage._execute(ctx=mock_ctx, workspace=mock_workspace, manifest=manifest)

    assert result.payload.rows_processed == 0
    assert result.data_folder is None
    mock_workspace.reset_data_dir.assert_not_called()


def test_write_stage_bypasses_on_empty_confirmed() -> None:
    """GIVEN a task manifest in EmptyConfirmed state.
    WHEN WriteActivity._execute runs.
    THEN it returns a 0-row payload immediately without staging data.
    """
    manifest = TaskManifest(
        job_id="job_5",
        run_id="run_5",
        dataset_id="orders",
        current_step_id="write",
        status=ExecutionStatus.RUNNING,
        dataset_state=EmptyConfirmed(target_step="extract"),
        is_empty_result_set=True,
    )

    mock_config = MagicMock()
    mock_config.target = "stg_orders"
    stage = WriteActivity(step=MagicMock(stage="write", config=mock_config))
    stage.config = mock_config

    mock_ctx = MagicMock()
    mock_ctx.step_id = "write"
    mock_workspace = MagicMock()

    result = stage._execute(ctx=mock_ctx, workspace=mock_workspace, manifest=manifest)

    assert result.payload.rows_processed == 0
    assert result.payload.destination == "stg_orders"


def test_publish_stage_bypasses_on_empty_confirmed() -> None:
    """GIVEN a task manifest in EmptyConfirmed state.
    WHEN PublishActivity._execute runs.
    THEN it logs and protects the production target without promotion.
    """
    manifest = TaskManifest(
        job_id="job_6",
        run_id="run_6",
        dataset_id="orders",
        current_step_id="publish",
        status=ExecutionStatus.RUNNING,
        dataset_state=EmptyConfirmed(target_step="extract"),
        is_empty_result_set=True,
    )

    mock_config = MagicMock()
    mock_config.target = "prod_orders"
    stage = PublishActivity(step=MagicMock(stage="publish", config=mock_config))
    stage.config = mock_config

    mock_ctx = MagicMock()
    mock_ctx.step_id = "publish"
    mock_workspace = MagicMock()

    result = stage._execute(ctx=mock_ctx, workspace=mock_workspace, manifest=manifest)

    assert result.payload.rows_processed == 0
    assert result.payload.final_path == "prod_orders"
