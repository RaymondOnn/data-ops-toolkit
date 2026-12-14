"""Process-level exception hooks and logging wrappers."""

import functools
import logging
import sys
import threading
from collections.abc import Callable
from types import TracebackType
from typing import ParamSpec, TypeVar

__all__ = [
    "catch_exception",
    "install_exception_hooks",
]

LOG = logging.getLogger(__name__)
P = ParamSpec("P")
R = TypeVar("R")


def install_exception_hooks() -> None:
    """Install top-level handlers for uncaught main and thread exceptions."""

    def global_handler(
        exctype: type[BaseException],
        value: BaseException,
        tb: TracebackType | None,
    ) -> None:
        if issubclass(exctype, KeyboardInterrupt):
            sys.__excepthook__(exctype, value, tb)
            return
        LOG.critical("Unhandled top-level exception", exc_info=(exctype, value, tb))

    def thread_handler(args: threading.ExceptHookArgs) -> None:
        if args.exc_value is not None:
            global_handler(args.exc_type, args.exc_value, args.exc_traceback)

    sys.excepthook = global_handler
    threading.excepthook = thread_handler


def catch_exception(func: Callable[P, R]) -> Callable[P, R]:
    """Log the failing function name and re-raise the exception."""

    @functools.wraps(func)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        section = func.__qualname__
        try:
            return func(*args, **kwargs)
        except Exception:
            LOG.error("Execution failed in [%s]", section)
            raise

    return wrapper
