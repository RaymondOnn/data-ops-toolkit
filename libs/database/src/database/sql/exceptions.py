from typing import ClassVar

from errors import ErrorDomain, InvalidConfig, TerminalError


class SQLCompilationFailed(TerminalError):
    """Raised when compilation fails due to mismatched syntax, missing keys, or type errors."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.DATA


class SQLConfigInvalid(InvalidConfig):
    """Raised when SQL configuration validation fails."""
