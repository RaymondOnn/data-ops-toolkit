"""Control flow exceptions for task recovery mechanisms.

These exceptions are not errors themselves, but signals from stages to the
executor indicating what recovery action should be taken.
"""

from typing import ClassVar

from errors import ControlFlowError, ErrorDomain, TransientError


class TryAgainLater(TransientError):
    """
    Signals a transient failure that requires retrying after a delay.

    Raised by a stage when a temporary issue occurs (e.g., network timeout,
    resource contention, service unavailability). The executor will wait
    for the specified duration before retrying the stage.
    """

    domain: ClassVar[ErrorDomain] = ErrorDomain.INFRA

    def __init__(self, reason: str, wait_seconds: int = 30, service_name: str | None = None):
        """
        Initialize the retry signal.

        Args:
            reason: The reason for requiring a retry.
            wait_seconds: Duration to wait before retrying (default 30).
            service_name: Optional name of the service that failed.
        """
        self.reason = reason
        self.wait_seconds = wait_seconds
        super().__init__(self.reason, service_name=service_name)


class RollbackRequired(ControlFlowError):
    """
    Signals that a prerequisite is missing and execution must rollback.

    Raised by a stage when it detects that a required artifact from a
    previous stage is missing or incomplete. The executor will jump back
    to the specified stage to recreate the missing dependency.
    """

    def __init__(self, target_step_id: str, reason: str):
        """
        Initialize the rollback signal.

        Args:
            target_step_id: The ID of the step to rollback to.
            reason: The reason for the rollback.
        """
        self.target_step_id = target_step_id
        self.reason = reason
        super().__init__(self.reason, context={"target_step_id": target_step_id})


class OutOfDiskSpace(TransientError):
    """
    Signals that the system is out of disk space and requires recovery actions.

    This exception is raised when the available disk space drops below the
    configured threshold. It triggers the orchestrator's self-healing
    mechanism to clean up old tasks and free up space.
    """

    domain: ClassVar[ErrorDomain] = ErrorDomain.INFRA

    def __init__(
        self,
        message: str,
        disk_usage: float | None = None,
        required_space: int | None = None,
        available_space: int | None = None,
        wait_seconds: int = 60,
    ):
        self.message = message
        self.disk_usage = disk_usage
        self.required_space = required_space
        self.available_space = available_space
        self.wait_seconds = wait_seconds
        # Keep DISK_PRESSURE service name for service outage compatibility.
        super().__init__(message, service_name="DISK_PRESSURE")


class ServiceUnavailable(TransientError):
    """Signals that an external service is temporarily unavailable."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.INFRA

    def __init__(self, reason: str, service_name: str, wait_seconds: int = 300):
        self.reason = reason
        self.wait_seconds = wait_seconds
        super().__init__(reason, service_name=service_name)


class ResourceNotFound(TransientError):
    """Signals that an expected upstream resource is not available yet."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.CONFIG

    def __init__(self, reason: str, service_name: str, resource: str, wait_seconds: int = 600):
        self.reason = reason
        self.resource = resource
        self.wait_seconds = wait_seconds
        super().__init__(reason, service_name=service_name, context={"resource": resource})
