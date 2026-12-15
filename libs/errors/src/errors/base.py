"""Shared exception taxonomy separating disposition from domain."""

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import ClassVar

__all__ = [
    "AuthFailure",
    "ControlFlowError",
    "Error",
    "ErrorDisposition",
    "ErrorDomain",
    "HostUnreachable",
    "InvalidConfig",
    "InvalidData",
    "NonFatalWarning",
    "ResourceNotFound",
    "TerminalError",
    "TransientError",
]

_EMPTY_CONTEXT: Mapping[str, object] = MappingProxyType({})


class ErrorDisposition(StrEnum):
    """Action that the runtime takes for an exception."""

    TRANSIENT = "transient"
    TERMINAL = "terminal"
    CONTROL_FLOW = "control_flow"
    WARNING = "warning"


class ErrorDomain(StrEnum):
    """Layer or subsystem that caused an error."""

    INFRA = "infra"
    AUTH = "auth"
    CONFIG = "config"
    DATA = "data"
    ORCHESTRATION = "orchestration"
    UNKNOWN = "unknown"


class Error(Exception):
    """Base class for all shared workspace exceptions."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.TERMINAL
    domain: ClassVar[ErrorDomain] = ErrorDomain.UNKNOWN

    def __init__(
        self,
        message: str = "",
        *,
        code: str | None = None,
        service_name: str | None = None,
        context: Mapping[str, object] | None = None,
    ) -> None:
        """Create an instance of the error with optional structured metadata."""
        self.code = code
        self.service_name = service_name
        self.context: Mapping[str, object] = (
            MappingProxyType(dict(context)) if context else _EMPTY_CONTEXT
        )
        super().__init__(message)


class TerminalError(Error):
    """Base class for errors that must not retry."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.TERMINAL


class TransientError(Error):
    """Base class for temporary errors that callers can retry."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.TRANSIENT


class ControlFlowError(Error):
    """Base class for orchestration signals such as rollback."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.CONTROL_FLOW
    domain: ClassVar[ErrorDomain] = ErrorDomain.ORCHESTRATION


class NonFatalWarning(Error):
    """Non-fatal issue that callers can record and continue past."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.WARNING


class AuthFailure(TerminalError):
    """Credentials or permissions failed validation."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.AUTH


class HostUnreachable(TransientError):
    """Target host or network service did not respond."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.INFRA


class ResourceNotFound(TerminalError):
    """Required resource does not exist."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.CONFIG


class InvalidConfig(TerminalError):
    """Configuration values failed validation."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.CONFIG


class InvalidData(TerminalError):
    """Input data violated a schema or format contract."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.DATA
