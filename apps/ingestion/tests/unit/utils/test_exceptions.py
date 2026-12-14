from errors import ControlFlowError, ErrorDisposition, ErrorDomain, InvalidData, TransientError
from ingestion.extras.quarantine.types import QuarantineThresholdExceeded
from ingestion.utils.exceptions import OutOfDiskSpace, RollbackRequired, TryAgainLater


class TestAppExceptions:
    """Unit tests for application-specific exception classes."""

    def test_retry_task_initialization(self):
        """
        GIVEN a reason, wait duration, and service name
        THEN the exception should store these attributes correctly
        WHEN TryAgainLater is instantiated
        """
        exc = TryAgainLater(reason="Connection timeout", wait_seconds=60, service_name="ClickHouse")

        assert exc.reason == "Connection timeout"
        assert exc.wait_seconds == 60
        assert exc.service_name == "ClickHouse"
        assert str(exc) == "Connection timeout"

    def test_retry_task_defaults(self):
        """
        GIVEN only a reason
        THEN the exception should use default wait duration and no service name
        WHEN TryAgainLater is instantiated
        """
        exc = TryAgainLater(reason="Transient error")

        assert exc.wait_seconds == 30
        assert exc.service_name is None

    def test_rewind_task_initialization(self):
        """
        GIVEN a target stage and a reason
        THEN the exception should store these attributes correctly
        WHEN RollbackRequired is instantiated
        """
        exc = RollbackRequired(target_stage="EXTRACT", reason="Missing upstream data")

        assert exc.target_stage == "EXTRACT"
        assert exc.reason == "Missing upstream data"
        assert str(exc) == "Missing upstream data"

    def test_exception_taxonomy_attributes(self) -> None:
        """
        GIVEN ingestion exceptions inheriting from libs/errors.
        WHEN callers inspect their base classes, disposition, and domain.
        THEN each exception exposes the expected taxonomy metadata.
        """
        # Arrange & Act
        retry_exc = TryAgainLater(reason="Timeout", service_name="s3")
        disk_exc = OutOfDiskSpace(message="Low disk")
        rollback_exc = RollbackRequired(target_step_id="extract", reason="Missing chunk")
        quarantine_exc = QuarantineThresholdExceeded(
            reason="rate",
            value=0.5,
            limit=0.1,
            rejects_seen=5,
            clean_seen=5,
            partition_key="2026-12-15",
        )

        # Assert
        assert isinstance(retry_exc, TransientError)
        assert retry_exc.disposition is ErrorDisposition.TRANSIENT
        assert retry_exc.domain is ErrorDomain.INFRA
        assert retry_exc.service_name == "s3"

        assert isinstance(disk_exc, TransientError)
        assert disk_exc.disposition is ErrorDisposition.TRANSIENT
        assert disk_exc.domain is ErrorDomain.INFRA
        assert disk_exc.service_name == "DISK_PRESSURE"

        assert isinstance(rollback_exc, ControlFlowError)
        assert rollback_exc.disposition is ErrorDisposition.CONTROL_FLOW
        assert rollback_exc.domain is ErrorDomain.ORCHESTRATION
        assert rollback_exc.context == {"target_step_id": "extract"}

        assert isinstance(quarantine_exc, InvalidData)
        assert quarantine_exc.disposition is ErrorDisposition.TERMINAL
        assert quarantine_exc.domain is ErrorDomain.DATA
