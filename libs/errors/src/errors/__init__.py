"""Shared exception taxonomy, warning collector, and process hooks."""

from errors.base import (
    AuthFailure,
    ControlFlowError,
    Error,
    ErrorDisposition,
    ErrorDomain,
    HostUnreachable,
    InvalidConfig,
    InvalidData,
    NonFatalWarning,
    ResourceNotFound,
    TerminalError,
    TransientError,
)
from errors.hooks import catch_exception, install_exception_hooks
from errors.warnings import WarningCollector, WarningRecord

__all__ = [
    "AuthFailure",
    "InvalidConfig",
    "ControlFlowError",
    "InvalidData",
    "Error",
    "ErrorDisposition",
    "ErrorDomain",
    "HostUnreachable",
    "NonFatalWarning",
    "ResourceNotFound",
    "TerminalError",
    "TransientError",
    "WarningCollector",
    "WarningRecord",
    "catch_exception",
    "install_exception_hooks",
]
