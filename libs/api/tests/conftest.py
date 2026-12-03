"""Shared fakes for API module tests.

All fakes are in-memory stubs that implement the small slice of the
niquests interface the production code uses. No monkeypatch, no patch.
"""

from collections.abc import Callable, Iterator
from types import TracebackType
from typing import Any, Self, cast

import niquests
import pytest


class FakeResponse:
    """Minimal niquests.Response stand-in."""

    def __init__(
        self,
        status_code: int = 200,
        json_body: Any = None,
        content: bytes = b"",
        is_json: bool = True,
    ) -> None:
        self.status_code = status_code
        self._json_body = json_body
        self.content = content
        self._is_json = is_json
        self.closed = False

    @property
    def is_json(self) -> bool:
        return self._is_json

    def json(self) -> Any:
        return self._json_body

    def iter_content(self, chunk_size: int = 8192) -> Iterator[bytes]:
        for i in range(0, len(self.content), chunk_size):
            yield self.content[i : i + chunk_size]

    def close(self) -> None:
        self.closed = True

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        self.close()
        return False


class FakeSession:
    """Minimal niquests.Session stand-in.

    Accepts either a single response or a factory callable. Calls are
    recorded in `requests`. Cast to niquests.Session at injection sites.
    """

    def __init__(
        self,
        response_or_factory: FakeResponse | Callable[[], FakeResponse],
    ) -> None:
        if isinstance(response_or_factory, FakeResponse):
            fixed = response_or_factory
            self._factory: Callable[[], FakeResponse] = lambda: fixed
        else:
            self._factory = response_or_factory
        self.proxies: dict[str, str] = {}
        self.verify: bool | str = True
        self.auth: Any = None
        self.requests: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.requests.append({"method": method, "url": url, **kwargs})
        return self._factory()


class _Attempt:
    """Single tenacity-style attempt context manager."""

    def __init__(self, suppress: bool = False) -> None:
        self._suppress = suppress

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        return self._suppress


class SingleAttemptRetrier:
    """Retrier that yields exactly one attempt, then stops.

    Exceptions from the attempt body propagate. Use this to test
    request/response handling without the real retry loop.
    """

    def __iter__(self) -> Iterator[_Attempt]:
        yield _Attempt(suppress=False)


class RetryOnceThenRaiseRetrier:
    """Retrier that yields two attempts. Attempt one suppresses, attempt two raises."""

    def __iter__(self) -> Iterator[_Attempt]:
        yield _Attempt(suppress=True)
        yield _Attempt(suppress=False)


class RecordingHooks:
    """Hooks implementation that records every event in order."""

    def __init__(self) -> None:
        self.events: list[tuple[str, Any]] = []

    def on_request(self, req: Any) -> None:
        self.events.append(("request", req))

    def on_response(self, req: Any, status: int) -> None:
        self.events.append(("response", (req, status)))

    def on_retry(self, req: Any, exc: Exception, attempt: int) -> None:
        self.events.append(("retry", (req, type(exc).__name__, attempt)))

    def on_page(self, endpoint: str, index: int, payload: Any) -> None:
        self.events.append(("page", (endpoint, index, payload)))


@pytest.fixture
def fake_response() -> FakeResponse:
    return FakeResponse(status_code=200)


@pytest.fixture
def recording_hooks() -> RecordingHooks:
    return RecordingHooks()


def as_response(fake: FakeResponse) -> niquests.Response:
    return cast(niquests.Response, fake)


def as_session(fake: FakeSession) -> niquests.Session:
    return cast(niquests.Session, fake)
