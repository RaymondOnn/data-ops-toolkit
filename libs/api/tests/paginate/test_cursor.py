"""Tests for api.paginate.cursor."""

from __future__ import annotations

from http import HTTPMethod
from typing import Any

import pytest
from api.paginate.cursor import (
    ODataNextLinkCursor,
    OffsetCursor,
    PageCursor,
    PageCursorType,
    PageNumberCursor,
    TokenCursor,
    infer_page_cursor,
)
from api.types import Request
from hypothesis import given, settings
from hypothesis import strategies as st


def _base_request() -> Request:
    return Request(method=HTTPMethod.GET, path_or_url="/x", params={"q": 1})


# ---------------------------------------------------------------------------
# TokenCursor
# ---------------------------------------------------------------------------


def test_token_cursor_returns_true_when_cursor_present() -> None:
    """GIVEN a TokenCursor and a body containing next_cursor
    WHEN I call update_state
    THEN the result is True and the stored cursor matches.
    """
    c = TokenCursor()
    assert c.update_state({"next_cursor": "abc"}) is True
    assert c.next_cursor == "abc"


def test_token_cursor_returns_false_when_cursor_missing() -> None:
    """GIVEN a TokenCursor and a body without next_cursor
    WHEN I call update_state
    THEN the result is False.
    """
    c = TokenCursor()
    assert c.update_state({"other": 1}) is False


def test_token_cursor_returns_false_for_non_dict_body() -> None:
    """GIVEN a TokenCursor and a non-dict body
    WHEN I call update_state
    THEN the result is False.
    """
    c = TokenCursor()
    assert c.update_state([1, 2]) is False


def test_token_cursor_reads_nested_path() -> None:
    """GIVEN a TokenCursor with cursor_path="paging.cursor"
    WHEN I feed a body with a nested value
    THEN the nested value is stored.
    """
    c = TokenCursor(cursor_path="paging.cursor")
    assert c.update_state({"paging": {"cursor": "deep"}}) is True
    assert c.next_cursor == "deep"


def test_token_cursor_get_params_includes_cursor() -> None:
    """GIVEN a TokenCursor that has just stored a cursor
    WHEN I call get_params
    THEN the result is the parameter dict with the cursor value.
    """
    c = TokenCursor(param_name="cursor")
    c.update_state({"next_cursor": "abc"})
    assert c.get_params() == {"cursor": "abc"}


# ---------------------------------------------------------------------------
# ODataNextLinkCursor
# ---------------------------------------------------------------------------


def test_odata_cursor_next_page_uses_url() -> None:
    """GIVEN an OData cursor and a body with @odata.nextLink
    WHEN I call next_page
    THEN the returned Request points at the next URL and has empty params.
    """
    c = ODataNextLinkCursor()
    body = {"@odata.nextLink": "https://api/x?$skip=10"}
    out = c.next_page(body, _base_request())
    assert out is not None
    assert out.path_or_url == "https://api/x?$skip=10"
    assert out.params == {}


def test_odata_cursor_next_page_returns_none_without_link() -> None:
    """GIVEN an OData cursor and a body with no nextLink
    WHEN I call next_page
    THEN the result is None.
    """
    c = ODataNextLinkCursor()
    assert c.next_page({"other": 1}, _base_request()) is None


# ---------------------------------------------------------------------------
# PageNumberCursor
# ---------------------------------------------------------------------------


def test_page_number_stops_at_total_pages_boundary() -> None:
    """GIVEN a PageNumberCursor with initial_page=2 and total_pages=2 in the body
    WHEN I call update_state
    THEN the result is False (mutation of < to <= fails this test).
    """
    c = PageNumberCursor(initial_page=2)
    assert c.update_state({"total_pages": 2}) is False


def test_page_number_continues_below_total_pages() -> None:
    """GIVEN a PageNumberCursor with initial_page=1 and total_pages=3
    WHEN I call update_state
    THEN the result is True and current_page becomes 2.
    """
    c = PageNumberCursor(initial_page=1)
    assert c.update_state({"total_pages": 3}) is True
    assert c.current_page == 2


def test_page_number_falls_back_to_data_path() -> None:
    """GIVEN a PageNumberCursor with no total_pages_path and a body with "data" list
    WHEN I call update_state
    THEN the result is True and current_page advances.
    """
    c = PageNumberCursor(total_pages_path=None, data_path="data", initial_page=1)
    assert c.update_state({"data": [1, 2]}) is True
    assert c.current_page == 2


def test_page_number_returns_false_on_empty_data() -> None:
    """GIVEN a PageNumberCursor with no total_pages_path and an empty data list
    WHEN I call update_state
    THEN the result is False.
    """
    c = PageNumberCursor(total_pages_path=None, data_path="data", initial_page=1)
    assert c.update_state({"data": []}) is False


# ---------------------------------------------------------------------------
# OffsetCursor
# ---------------------------------------------------------------------------


def test_offset_advances_when_batch_is_full() -> None:
    """GIVEN an OffsetCursor with limit=2 and a body with 2 results
    WHEN I call update_state
    THEN the result is True and offset becomes 2 (boundary: >= mutation fails on <).
    """
    c = OffsetCursor(limit=2, data_path="results")
    assert c.update_state({"results": [1, 2]}) is True
    assert c.offset == 2


def test_offset_stops_when_batch_is_short() -> None:
    """GIVEN an OffsetCursor with limit=3 and a body with 2 results
    WHEN I call update_state
    THEN the result is False.
    """
    c = OffsetCursor(limit=3, data_path="results")
    assert c.update_state({"results": [1, 2]}) is False


def test_offset_get_params_includes_offset_and_limit() -> None:
    """GIVEN an OffsetCursor
    WHEN I call get_params
    THEN the result has both offset and limit keys.
    """
    c = OffsetCursor(limit=5)
    params = c.get_params()
    assert params["offset"] == 0
    assert params["limit"] == 5


# ---------------------------------------------------------------------------
# infer_page_cursor
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "body, expected_type",
    [
        ([{"x": 1}], None),
        (42, None),
        ({"@odata.nextLink": "https://x"}, ODataNextLinkCursor),
        ({"page": 1, "total_pages": 5}, PageNumberCursor),
        ({"offset": 0, "limit": 100}, OffsetCursor),
        ({"next_cursor": "c1"}, TokenCursor),
        ({"next_page_token": "t1"}, TokenCursor),
        ({"other": 1}, None),
    ],
)
def test_infer_page_cursor_matrix(body: Any, expected_type: type[PageCursor] | None) -> None:
    """GIVEN a response body shape
    WHEN I call infer_page_cursor
    THEN the returned cursor matches the expected type (or None).
    """
    cursor = infer_page_cursor(body)
    if expected_type is None:
        assert cursor is None
    else:
        assert isinstance(cursor, expected_type)


def test_infer_page_cursor_returns_none_for_plain_list() -> None:
    """GIVEN a top-level list body
    WHEN I call infer_page_cursor
    THEN None is returned.
    """
    assert infer_page_cursor([1, 2, 3]) is None


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------


def test_cursor_types_registered() -> None:
    """GIVEN the PageCursorType enum
    WHEN I check the registry contains each non-AUTO member
    THEN every concrete type resolves via PageCursor.create.
    """
    for t in PageCursorType:
        if t is PageCursorType.AUTO:
            continue
        cursor = PageCursor.create(t.value)
        assert isinstance(cursor, PageCursor)


# ---------------------------------------------------------------------------
# Property test
# ---------------------------------------------------------------------------


@settings(max_examples=100, deadline=None)
@given(
    n=st.integers(min_value=1, max_value=20),
    limit=st.integers(min_value=1, max_value=20),
)
def test_offset_cursor_advances_iff_batch_at_least_limit(n: int, limit: int) -> None:
    """GIVEN an OffsetCursor with the given limit and a body of n results
    WHEN I call update_state
    THEN the result is True if and only if n >= limit.
    """
    c = OffsetCursor(limit=limit, data_path="results")
    advanced = c.update_state({"results": list(range(n))})
    assert advanced is (n >= limit)
