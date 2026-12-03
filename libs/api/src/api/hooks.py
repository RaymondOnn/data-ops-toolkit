# api/hooks.py
import logging
from typing import Any, Protocol

from .types import Request

LOG = logging.getLogger(__name__)


class Hooks(Protocol):
    def on_request(self, req: Request) -> None: ...
    def on_response(self, req: Request, status: int) -> None: ...
    def on_retry(self, req: Request, exc: Exception, attempt: int) -> None: ...
    def on_page(self, endpoint: str, index: int, payload: Any) -> None: ...


class NoOpHooks:  # default
    def on_request(self, req):
        pass

    def on_response(self, req, status):
        pass

    def on_retry(self, req, exc, attempt):
        pass

    def on_page(self, endpoint, index, size):
        pass


class LoggingHooks:
    """Logs every hook event. Useful during development to see the pipeline."""

    def on_request(self, req: Request) -> None:
        LOG.debug("→ %s %s params=%s", req.method.value, req.path_or_url, req.params)

    def on_response(self, req: Request, status: int) -> None:
        LOG.debug("← %d %s", status, req.path_or_url)

    def on_retry(self, req: Request, exc: Exception, attempt: int) -> None:
        LOG.warning(
            "retry #%d %s %s: %s: %s",
            attempt,
            req.method.value,
            req.path_or_url,
            type(exc).__name__,
            exc,
        )

    def on_page(self, endpoint: str, index: int, payload: Any) -> None:
        kind = type(payload).__name__
        size = len(payload) if isinstance(payload, (list | bytes | str | dict)) else "?"
        LOG.info("page %s#%d (%s, size=%s)", endpoint or "?", index, kind, size)
