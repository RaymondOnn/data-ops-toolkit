"""Custom exceptions for network diagnostics."""

from typing import ClassVar

from errors import ErrorDomain, TerminalError


class NetworkDiagnosticFault(TerminalError):
    """Base exception for network diagnostic errors."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.INFRA


class CheckDependencyFailed(NetworkDiagnosticFault):
    """Raised when a diagnostic check dependency fails."""

    pass


class CheckExecutionFailed(NetworkDiagnosticFault):
    """Raised when a diagnostic check fails to execute."""

    pass


class ReporterFailed(NetworkDiagnosticFault):
    """Raised when a reporter fails to output results."""

    pass
