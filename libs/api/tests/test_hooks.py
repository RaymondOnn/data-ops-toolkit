"""Tests for api.hooks."""

import logging
from http import HTTPMethod

import pytest
from api.hooks import LoggingHooks, NoOpHooks
from api.types import Request


def _req() -> Request:
    return Request(method=HTTPMethod.GET, path_or_url="/users")


def test_no_op_hooks_accept_all_callbacks() -> None:
    """GIVEN a NoOpHooks instance
    WHEN I call every hook method
    THEN no exception is raised.
    """
    h = NoOpHooks()
    h.on_request(_req())
    h.on_response(_req(), 200)
    h.on_retry(_req(), RuntimeError("boom"), 1)
    h.on_page("/users", 0, {"a": 1})


def test_logging_hooks_request_emits_debug(caplog: pytest.LogCaptureFixture) -> None:
    """GIVEN a LoggingHooks instance
    WHEN I call on_request
    THEN a DEBUG log contains the method and path.
    """
    with caplog.at_level(logging.DEBUG):
        LoggingHooks().on_request(_req())
    assert any("GET" in r.getMessage() and "/users" in r.getMessage() for r in caplog.records)


def test_logging_hooks_response_emits_debug(caplog: pytest.LogCaptureFixture) -> None:
    """GIVEN a LoggingHooks instance
    WHEN I call on_response with status 200
    THEN a DEBUG log contains "200".
    """
    with caplog.at_level(logging.DEBUG):
        LoggingHooks().on_response(_req(), 200)
    assert any("200" in r.getMessage() for r in caplog.records)


def test_logging_hooks_retry_emits_warning(caplog: pytest.LogCaptureFixture) -> None:
    """GIVEN a LoggingHooks instance
    WHEN I call on_retry with attempt 1
    THEN a WARNING log mentions the attempt number.
    """
    with caplog.at_level(logging.WARNING):
        LoggingHooks().on_retry(_req(), RuntimeError("boom"), 1)
    assert any("retry" in r.getMessage().lower() and "1" in r.getMessage() for r in caplog.records)


def test_logging_hooks_page_emits_info(caplog: pytest.LogCaptureFixture) -> None:
    """GIVEN a LoggingHooks instance
    WHEN I call on_page with a list payload
    THEN an INFO log mentions the endpoint name.
    """
    with caplog.at_level(logging.INFO):
        LoggingHooks().on_page("/users", 0, [1, 2, 3])
    assert any("/users" in r.getMessage() for r in caplog.records)
