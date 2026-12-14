"""Tests for api.retry."""

from __future__ import annotations

import niquests
import pytest
from api.exceptions import APIConnectionFailed, APIResponseFault, APIServerFault
from api.extras.retry import (
    DEFAULT_STATUS_FORCELIST,
    build_api_retrier,
    is_api_retryable_error,
)
from tenacity import Retrying


def _server_error() -> APIServerFault:
    return APIServerFault("boom")


def _response_error(status: int) -> APIResponseFault:
    return APIResponseFault("resp", status_code=status)


def _connection_error() -> APIConnectionFailed:
    return APIConnectionFailed("net", url="https://x", cause=OSError("net"))


# ---------------------------------------------------------------------------
# is_api_retryable_error
# ---------------------------------------------------------------------------


def test_server_error_is_retryable() -> None:
    """GIVEN an APIServerFault
    WHEN I check retryability
    THEN the result is True.
    """
    assert is_api_retryable_error(_server_error()) is True


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_response_error_with_forcelist_status_is_retryable(status: int) -> None:
    """GIVEN an APIResponseFault whose status is in the forcelist
    WHEN I check retryability
    THEN the result is True.
    """
    assert is_api_retryable_error(_response_error(status)) is True


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
def test_response_error_outside_forcelist_is_not_retryable(status: int) -> None:
    """GIVEN an APIResponseFault whose status is outside the forcelist
    WHEN I check retryability
    THEN the result is False.
    """
    assert is_api_retryable_error(_response_error(status)) is False


def test_connection_error_is_retryable() -> None:
    """GIVEN an APIConnectionFailed
    WHEN I check retryability
    THEN the result is True.
    """
    assert is_api_retryable_error(_connection_error()) is True


def test_niquests_connection_error_is_retryable() -> None:
    """GIVEN a niquests.ConnectionError
    WHEN I check retryability
    THEN the result is True.
    """
    assert is_api_retryable_error(niquests.ConnectionError("boom")) is True


def test_niquests_timeout_is_retryable() -> None:
    """GIVEN a niquests.Timeout
    WHEN I check retryability
    THEN the result is True.
    """
    assert is_api_retryable_error(niquests.Timeout("boom")) is True


def test_generic_value_error_is_not_retryable() -> None:
    """GIVEN a ValueError
    WHEN I check retryability
    THEN the result is False.
    """
    assert is_api_retryable_error(ValueError("bad")) is False


def test_custom_forcelist_excludes_default_statuses() -> None:
    """GIVEN a custom forcelist that omits 500
    WHEN I check an APIResponseFault with status 500
    THEN the result is False.
    """
    assert is_api_retryable_error(_response_error(500), status_forcelist=(429,)) is False


def test_custom_forcelist_includes_extra_status() -> None:
    """GIVEN a custom forcelist that includes 418
    WHEN I check an APIResponseFault with status 418
    THEN the result is True.
    """
    assert is_api_retryable_error(_response_error(418), status_forcelist=(418,)) is True


# ---------------------------------------------------------------------------
# build_api_retrier
# ---------------------------------------------------------------------------


def test_build_api_retrier_returns_retrying_instance() -> None:
    """GIVEN no arguments
    WHEN I call build_api_retrier
    THEN the result is a tenacity Retrying instance.
    """
    retrier = build_api_retrier()
    assert isinstance(retrier, Retrying)


def test_build_api_retrier_accepts_all_parameters() -> None:
    """GIVEN all explicit parameters
    WHEN I call build_api_retrier
    THEN no error is raised and a Retrying is returned.
    """
    retrier = build_api_retrier(
        max_attempts=2,
        min_backoff=0.01,
        max_backoff=0.1,
        status_forcelist=(500,),
        reraise=False,
    )
    assert isinstance(retrier, Retrying)


def test_default_forcelist_contains_expected_values() -> None:
    """GIVEN the DEFAULT_STATUS_FORCELIST
    WHEN I inspect it
    THEN it contains 429, 500, 502, 503, and 504.
    """
    assert set(DEFAULT_STATUS_FORCELIST) == {429, 500, 502, 503, 504}
