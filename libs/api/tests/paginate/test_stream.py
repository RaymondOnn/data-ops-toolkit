"""Tests for api.paginate.stream."""

from __future__ import annotations

from http import HTTPMethod
from typing import Any, cast

import pytest
from api.paginate.cursor import TokenCursor
from api.paginate.stream import iter_pages, iter_pages_prefetch
from api.payload import PayloadReader
from api.tests.conftest import FakeResponse, as_response
from api.types import Request


class _FakeClient:
    """Minimal RESTClient stand-in exposing only `send`."""

    def __init__(self, responses: list[FakeResponse]) -> None:
        self._responses = list(responses)
        self.sent: list[Request] = []

    def send(self, req: Request) -> Any:
        self.sent.append(req)
        return as_response(self._responses.pop(0))


class _StaticReader(PayloadReader):
    """PayloadReader that returns a fixed list of payloads in order."""

    def __init__(self, payloads: list[Any]) -> None:
        self._payloads = list(payloads)

    def read(self, resp: Any) -> Any:
        if not self._payloads:
            return iter(())
        return iter([self._payloads.pop(0)])


def _request() -> Request:
    return Request(method=HTTPMethod.GET, path_or_url="/x")


# ---------------------------------------------------------------------------
# iter_pages
# ---------------------------------------------------------------------------


def test_iter_pages_single_page_no_cursor() -> None:
    """GIVEN one response and no cursor
    WHEN I call iter_pages
    THEN exactly one payload is yielded.
    """
    client = _FakeClient([FakeResponse(status_code=200)])
    reader = _StaticReader([{"a": 1}])
    payloads = list(iter_pages(cast("Any", client), _request(), payload_reader=reader))
    assert payloads == [{"a": 1}]
    assert len(client.sent) == 1


def test_iter_pages_stops_when_reader_yields_nothing() -> None:
    """GIVEN a reader that yields nothing on the first page
    WHEN I call iter_pages
    THEN no payloads are yielded.
    """
    client = _FakeClient([FakeResponse()])
    payloads = list(iter_pages(cast("Any", client), _request(), payload_reader=_StaticReader([])))
    assert payloads == []


def test_iter_pages_with_cursor_follows_pages() -> None:
    """GIVEN two pages driven by a TokenCursor
    WHEN I call iter_pages
    THEN two payloads are yielded and two requests are sent.
    """
    client = _FakeClient([FakeResponse(), FakeResponse()])
    reader = _StaticReader(
        [
            {"data": [1], "next_cursor": "c2"},
            {"data": [2]},
        ]
    )
    cursor = TokenCursor()
    payloads = list(iter_pages(cast("Any", client), _request(), cursor, payload_reader=reader))
    assert payloads == [
        {"data": [1], "next_cursor": "c2"},
        {"data": [2]},
    ]
    assert len(client.sent) == 2


def test_iter_pages_terminates_on_non_dict_payload() -> None:
    """GIVEN a bytes payload on the first page
    WHEN I call iter_pages
    THEN exactly one payload is yielded and no more requests are sent.
    """
    client = _FakeClient([FakeResponse(), FakeResponse()])
    reader = _StaticReader([b"raw"])
    payloads = list(iter_pages(cast("Any", client), _request(), payload_reader=reader))
    assert payloads == [b"raw"]
    assert len(client.sent) == 1


def test_iter_pages_respects_max_pages() -> None:
    """GIVEN a cursor that would paginate forever and max_pages=2
    WHEN I call iter_pages
    THEN exactly two payloads are yielded (mutation of >= to > breaks at exactly 2).
    """
    client = _FakeClient([FakeResponse() for _ in range(10)])
    reader = _StaticReader(
        [
            {"data": [1], "next_cursor": "c2"},
            {"data": [2], "next_cursor": "c3"},
            {"data": [3], "next_cursor": "c4"},
        ]
    )
    cursor = TokenCursor()
    payloads = list(
        iter_pages(cast("Any", client), _request(), cursor, payload_reader=reader, max_pages=2)
    )
    assert len(payloads) == 2


# ---------------------------------------------------------------------------
# iter_pages_prefetch
# ---------------------------------------------------------------------------


def test_prefetch_yields_payloads_in_order() -> None:
    """GIVEN multiple pages through prefetch
    WHEN I consume all payloads
    THEN the payloads arrive in the same order as iter_pages would yield them.
    """
    client = _FakeClient([FakeResponse() for _ in range(2)])
    reader = _StaticReader(
        [
            {"data": [1], "next_cursor": "c2"},
            {"data": [2]},
        ]
    )
    cursor = TokenCursor()
    payloads = list(
        iter_pages_prefetch(
            cast("Any", client), _request(), cursor, payload_reader=reader, buffer=1
        )
    )
    assert payloads == [
        {"data": [1], "next_cursor": "c2"},
        {"data": [2]},
    ]


def test_prefetch_rejects_zero_buffer() -> None:
    """GIVEN buffer=0
    WHEN I call iter_pages_prefetch
    THEN ValueError is raised (mutation of < to <= breaks on 0).
    """
    client = _FakeClient([])
    with pytest.raises(ValueError, match="buffer must be >= 1"):
        list(
            iter_pages_prefetch(
                cast("Any", client), _request(), payload_reader=_StaticReader([]), buffer=0
            )
        )


def test_prefetch_propagates_exception_from_producer() -> None:
    """GIVEN a client whose second send raises
    WHEN I consume iter_pages_prefetch
    THEN the exception reaches the caller.
    """

    class _RaisingClient:
        def __init__(self) -> None:
            self.calls = 0

        def send(self, req: Request) -> Any:
            self.calls += 1
            if self.calls == 2:
                raise RuntimeError("boom")
            return as_response(FakeResponse())

    reader = _StaticReader(
        [
            {"data": [1], "next_cursor": "c2"},
            {"data": [2]},
        ]
    )
    cursor = TokenCursor()
    client = _RaisingClient()
    with pytest.raises(RuntimeError, match="boom"):
        list(
            iter_pages_prefetch(
                cast("Any", client), _request(), cursor, payload_reader=reader, buffer=1
            )
        )
