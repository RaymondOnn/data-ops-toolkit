"""Tests for structured RetryInfo and BlockedInfo state handling (Item 2).

Follows the GIVEN-WHEN-THEN test documentation standard in GEMINI.md.
"""

from typing import Any
from unittest.mock import MagicMock

import msgspec
from ingestion.core.models.task import (
    BLOCKED_MARKER,
    RETRY_MARKER,
    BlockedInfo,
    ExecutionStatus,
    RetryInfo,
    TaskManifest,
    TaskManifestFile,
    TaskRef,
)
from ingestion.core.orchestrator.common.task.session import TaskSession


def test_retry_info_serialization() -> None:
    """GIVEN a TaskManifest with structured RetryInfo.
    WHEN serialized to JSON and deserialized.
    THEN all RetryInfo attributes match exactly.
    """
    retry = RetryInfo(
        retry_at="2026-11-14T09:00:00",
        reason="Network timeout to upstream",
        wait_seconds=60.0,
        attempt=2,
    )
    manifest = TaskManifest(
        job_id="test_job",
        run_id="run_101",
        dataset_id="orders",
        current_step_id="extract",
        status=ExecutionStatus.RETRY,
        retry_count=1,
        retry_info=retry,
    )

    encoded = msgspec.json.encode(manifest)
    decoded = msgspec.json.decode(encoded, type=TaskManifest)

    assert decoded.status == ExecutionStatus.RETRY
    assert decoded.retry_info is not None
    assert decoded.retry_info.attempt == 2
    assert decoded.retry_info.wait_seconds == 60.0
    assert decoded.retry_info.reason == "Network timeout to upstream"


def test_blocked_info_serialization() -> None:
    """GIVEN a TaskManifest with structured BlockedInfo.
    WHEN serialized to JSON and deserialized.
    THEN all BlockedInfo attributes match exactly.
    """
    blocked = BlockedInfo(
        blocked_by="clickhouse_db",
        reason="Connection refused: port 9000",
        service="clickhouse_db",
    )
    manifest = TaskManifest(
        job_id="test_job",
        run_id="run_102",
        dataset_id="orders",
        current_step_id="write",
        status=ExecutionStatus.BLOCKED,
        blocked_info=blocked,
    )

    encoded = msgspec.json.encode(manifest)
    decoded = msgspec.json.decode(encoded, type=TaskManifest)

    assert decoded.status == ExecutionStatus.BLOCKED
    assert decoded.blocked_info is not None
    assert decoded.blocked_info.blocked_by == "clickhouse_db"
    assert decoded.blocked_info.service == "clickhouse_db"


def test_session_increments_retry_from_manifest_without_marker_file() -> None:
    """GIVEN a TaskManifest with RetryInfo and status RETRY but no marker file.
    WHEN TaskSession enters the execution context.
    THEN retry_count increments to attempt count and retry_info is cleared.
    """
    retry = RetryInfo(
        retry_at="2026-11-14T09:00:00",
        reason="Rate limit exceeded",
        wait_seconds=30.0,
        attempt=3,
    )
    manifest = TaskManifest(
        job_id="job_a",
        run_id="run_a",
        dataset_id="ds_a",
        current_step_id="extract",
        status=ExecutionStatus.RETRY,
        retry_count=2,
        retry_info=retry,
    )

    mock_workspace = MagicMock()
    mock_workspace.exists.return_value = True
    mock_workspace.path = MagicMock()
    # Marker file does NOT exist on disk
    (mock_workspace.path / RETRY_MARKER).exists.return_value = False

    mock_exec_ctx = MagicMock()
    mock_task_ref = MagicMock(spec=TaskRef)
    mock_task_ref.identity.run_id = "run_a"
    mock_task_ref.identity.job_id = "job_a"
    mock_task_ref.id_key = "job_a:ds_a:2026-01-01"
    mock_task_ref.step_id = "extract"
    mock_task_ref.with_updates.return_value = mock_task_ref

    session = TaskSession(
        worker_id="worker-1",
        exec_ctx=mock_exec_ctx,
        task_ref=mock_task_ref,
        manifest=manifest,
        workspace=mock_workspace,
        log=MagicMock(),
    )

    # Mock TaskManifestFile.update to simulate atomic persistence
    def _fake_update(workspace: Any, updates: dict[str, Any]) -> TaskManifest:
        return TaskManifest(
            job_id=manifest.job_id,
            run_id=manifest.run_id,
            dataset_id=manifest.dataset_id,
            current_step_id=updates.get("current_step_id", manifest.current_step_id),
            status=ExecutionStatus(updates.get("status", manifest.status)),
            retry_count=updates.get("retry_count", manifest.retry_count),
            retry_info=updates.get("retry_info"),
            blocked_info=updates.get("blocked_info"),
        )

    orig_update = TaskManifestFile.update
    TaskManifestFile.update = staticmethod(_fake_update)
    try:
        session.__enter__()

        assert session.manifest.status == ExecutionStatus.RUNNING
        assert session.manifest.retry_count == 3
        assert session.manifest.retry_info is None

        # Verify filesystem cleanup was called
        mock_workspace.remove_marker.assert_any_call(RETRY_MARKER)
        mock_workspace.remove_marker.assert_any_call(BLOCKED_MARKER)
    finally:
        TaskManifestFile.update = orig_update


def test_session_clears_blocked_info_on_entry() -> None:
    """GIVEN a TaskManifest in BLOCKED status with BlockedInfo.
    WHEN TaskSession enters after service unblocks.
    THEN blocked_info is cleared and status transitions to RUNNING.
    """
    blocked = BlockedInfo(
        blocked_by="s3_vault",
        reason="Service 503 unavailable",
    )
    manifest = TaskManifest(
        job_id="job_b",
        run_id="run_b",
        dataset_id="ds_b",
        current_step_id="write",
        status=ExecutionStatus.BLOCKED,
        blocked_info=blocked,
    )

    mock_workspace = MagicMock()
    mock_workspace.exists.return_value = True
    mock_workspace.path = MagicMock()
    (mock_workspace.path / RETRY_MARKER).exists.return_value = False

    mock_exec_ctx = MagicMock()
    mock_task_ref = MagicMock(spec=TaskRef)
    mock_task_ref.identity.run_id = "run_b"
    mock_task_ref.identity.job_id = "job_b"
    mock_task_ref.id_key = "job_b:ds_b:2026-01-01"
    mock_task_ref.step_id = "write"
    mock_task_ref.with_updates.return_value = mock_task_ref

    session = TaskSession(
        worker_id="worker-2",
        exec_ctx=mock_exec_ctx,
        task_ref=mock_task_ref,
        manifest=manifest,
        workspace=mock_workspace,
        log=MagicMock(),
    )

    def _fake_update(workspace: Any, updates: dict[str, Any]) -> TaskManifest:
        return TaskManifest(
            job_id=manifest.job_id,
            run_id=manifest.run_id,
            dataset_id=manifest.dataset_id,
            current_step_id=updates.get("current_step_id", manifest.current_step_id),
            status=ExecutionStatus(updates.get("status", manifest.status)),
            retry_count=updates.get("retry_count", manifest.retry_count),
            retry_info=updates.get("retry_info"),
            blocked_info=updates.get("blocked_info"),
        )

    orig_update = TaskManifestFile.update
    TaskManifestFile.update = staticmethod(_fake_update)
    try:
        session.__enter__()

        assert session.manifest.status == ExecutionStatus.RUNNING
        assert session.manifest.blocked_info is None
        mock_workspace.remove_marker.assert_any_call(BLOCKED_MARKER)
    finally:
        TaskManifestFile.update = orig_update
