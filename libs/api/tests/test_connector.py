"""Tests for api.connector.

The connector is built with an injected session and retrier. No monkeypatch.
"""

from collections.abc import Iterator
from http import HTTPMethod
from typing import Any

import pytest
from api.config import EndpointSpec, PluginConfig
from api.connector import APIConnector
from api.paginate.cursor import PageCursorType
from api.parse import ParserType

from .conftest import FakeResponse, FakeSession, SingleAttemptRetrier, as_session


def _connector(
    session: FakeSession | None = None,
    endpoints: dict[str, EndpointSpec | dict[str, Any]] | None = None,
) -> APIConnector:
    return APIConnector(
        base_url="https://api.example.com",
        endpoints=endpoints,
        session=as_session(session or FakeSession(FakeResponse())),
        retrier=SingleAttemptRetrier(),
    )


class _FixedPaginateConnector(APIConnector):
    """Test subclass that yields canned payloads from paginate()."""

    def __init__(self, payloads: list[Any], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._payloads = payloads

    def paginate(self, endpoint_name: str, **kwargs: Any) -> Iterator[Any]:
        yield from self._payloads


# ---------------------------------------------------------------------------
# _spec
# ---------------------------------------------------------------------------


def test_spec_returns_registered_endpoint_spec() -> None:
    """GIVEN an endpoint registered as "users"
    WHEN I resolve the spec for "users"
    THEN the same EndpointSpec instance is returned.
    """
    spec = EndpointSpec(path="/users")
    conn = _connector(endpoints={"users": spec})
    assert conn._spec("users") is spec


def test_spec_builds_adhoc_spec_for_unknown_name() -> None:
    """GIVEN an endpoint name that is not registered
    WHEN I resolve the spec for "https://other.example.com/x"
    THEN a new EndpointSpec is returned with that path.
    """
    conn = _connector()
    spec = conn._spec("https://other.example.com/x")
    assert spec.path == "https://other.example.com/x"


def test_spec_converts_dict_to_endpoint_spec() -> None:
    """GIVEN an endpoint config as a plain dict
    WHEN I construct the connector
    THEN the endpoint is stored as an EndpointSpec.
    """
    conn = _connector(endpoints={"users": {"path": "/users", "method": "POST"}})
    spec = conn._spec("users")
    assert isinstance(spec, EndpointSpec)
    assert spec.method == HTTPMethod.POST


# ---------------------------------------------------------------------------
# Strategy builders
# ---------------------------------------------------------------------------


def test_build_cursor_returns_none_when_no_paginator() -> None:
    """GIVEN an EndpointSpec with no paginator
    WHEN I build a cursor
    THEN the result is None.
    """
    conn = _connector()
    assert conn._build_cursor(EndpointSpec(path="/x")) is None


def test_build_cursor_raises_for_custom_without_class_path() -> None:
    """GIVEN an EndpointSpec with custom paginator and no class_path
    WHEN I build a cursor
    THEN ValueError is raised.
    """
    from api.paginate.cursor import PageCursorConfig

    spec = EndpointSpec(
        path="/x",
        paginator=PageCursorConfig(type=PageCursorType.CUSTOM_PYTHON),
    )
    with pytest.raises(ValueError, match="class_path"):
        _connector()._build_cursor(spec)


def test_build_payload_reader_returns_default_for_smart() -> None:
    """GIVEN an EndpointSpec with no payload_reader
    WHEN I build the reader
    THEN the module default reader is returned.
    """
    from api.payload import DEFAULT_PAYLOAD_READER

    reader = _connector()._build_payload_reader(EndpointSpec(path="/x"))
    assert reader is DEFAULT_PAYLOAD_READER


def test_build_payload_reader_raises_for_custom_without_class_path() -> None:
    """GIVEN a custom payload reader config with no class_path
    WHEN I build the reader
    THEN ValueError is raised.
    """
    spec = EndpointSpec(
        path="/x",
        payload_reader=PluginConfig(type="custom_python"),
    )
    with pytest.raises(ValueError, match="class_path"):
        _connector()._build_payload_reader(spec)


def test_build_parser_defaults_to_json() -> None:
    """GIVEN an EndpointSpec with no parser
    WHEN I build the parser
    THEN the parser is a JSONParser.
    """
    from api.parse import JSONParser

    parser = _connector()._build_parser(EndpointSpec(path="/x"))
    assert isinstance(parser, JSONParser)


def test_build_parser_returns_tabular_when_configured() -> None:
    """GIVEN a TABULAR parser config
    WHEN I build the parser
    THEN the parser is a TabularParser.
    """
    from api.parse import TabularParser

    spec = EndpointSpec(path="/x", parser=PluginConfig(type=ParserType.TABULAR))
    parser = _connector()._build_parser(spec)
    assert isinstance(parser, TabularParser)


def test_build_parser_raises_for_custom_without_class_path() -> None:
    """GIVEN a custom parser config with no class_path
    WHEN I build the parser
    THEN ValueError is raised.
    """
    spec = EndpointSpec(path="/x", parser=PluginConfig(type=ParserType.CUSTOM_PYTHON))
    with pytest.raises(ValueError, match="class_path"):
        _connector()._build_parser(spec)


# ---------------------------------------------------------------------------
# fetch_df via injected paginate
# ---------------------------------------------------------------------------


def test_fetch_df_parses_each_payload() -> None:
    """GIVEN a connector whose paginate yields two dict payloads
    WHEN I call fetch_df
    THEN I receive two DataFrames, one per payload.
    """
    conn = _FixedPaginateConnector(
        payloads=[{"a": 1}, {"a": 2}], base_url="https://api.example.com"
    )
    frames = list(conn.fetch_df("any"))
    assert len(frames) == 2
    assert frames[0]["a"][0] == 1
    assert frames[1]["a"][0] == 2


def test_fetch_df_skips_empty_parses() -> None:
    """GIVEN a paginate that yields one dict and one empty list
    WHEN I call fetch_df
    THEN only the dict payload produces a DataFrame.
    """
    conn = _FixedPaginateConnector(payloads=[{"a": 1}, []], base_url="https://api.example.com")
    frames = list(conn.fetch_df("any"))
    assert len(frames) == 1


def test_to_frame_concatenates_all_pages() -> None:
    """GIVEN a connector yielding two payloads of one row each
    WHEN I call to_frame
    THEN the resulting DataFrame has two rows.
    """
    conn = _FixedPaginateConnector(
        payloads=[{"a": 1}, {"a": 2}], base_url="https://api.example.com"
    )
    df = conn.to_frame("any")
    assert df.shape[0] == 2
    assert df["a"].to_list() == [1, 2]


def test_to_frame_returns_empty_when_no_payloads() -> None:
    """GIVEN a connector yielding no payloads
    WHEN I call to_frame
    THEN the result is an empty DataFrame.
    """
    conn = _FixedPaginateConnector(payloads=[], base_url="https://api.example.com")
    df = conn.to_frame("any")
    assert df.is_empty()


def test_extract_yields_row_dicts() -> None:
    """GIVEN a connector yielding a two-row payload
    WHEN I call extract
    THEN I receive two row dicts.
    """
    conn = _FixedPaginateConnector(
        payloads=[[{"a": 1}, {"a": 2}]], base_url="https://api.example.com"
    )
    rows = list(conn.extract("any"))
    assert len(rows) == 2
    assert rows[0]["a"] == 1


# ---------------------------------------------------------------------------
# parse_payloads
# ---------------------------------------------------------------------------


def test_parse_payloads_uses_endpoint_parser() -> None:
    """GIVEN an endpoint named "users" with a default parser
    WHEN I parse a list payload for that endpoint
    THEN the result is a two-row DataFrame.
    """
    conn = _connector(endpoints={"users": EndpointSpec(path="/users")})
    df = conn.parse_payloads([{"a": 1}, {"a": 2}], "users")
    assert df.shape[0] == 2


# ---------------------------------------------------------------------------
# Escape hatches: delegation
# ---------------------------------------------------------------------------


def test_get_delegates_to_client() -> None:
    """GIVEN a connector with a fake session returning 200
    WHEN I call get("/x")
    THEN the returned response has status 200.
    """
    resp = FakeResponse(status_code=200)
    conn = _connector(session=FakeSession(resp))
    assert conn.get("/x") is resp


def test_post_delegates_to_client() -> None:
    """GIVEN a connector with a fake session returning 201
    WHEN I call post
    THEN the returned response has status 201.
    """
    resp = FakeResponse(status_code=201)
    conn = _connector(session=FakeSession(resp))
    assert conn.post("/x", json_body={"a": 1}).status_code == 201


def test_delete_delegates_to_client() -> None:
    """GIVEN a connector with a fake session returning 204
    WHEN I call delete
    THEN the returned response has status 204.
    """
    resp = FakeResponse(status_code=204)
    conn = _connector(session=FakeSession(resp))
    assert conn.delete("/x").status_code == 204


def test_download_delegates_to_client(tmp_path) -> None:
    """GIVEN a connector with a fake session returning content
    WHEN I call download
    THEN the destination file contains the response content.
    """
    resp = FakeResponse(status_code=200, content=b"payload")
    conn = _connector(session=FakeSession(resp))
    out = tmp_path / "file.bin"
    returned = conn.download("/d", str(out))
    assert returned == str(out)
    assert out.read_bytes() == b"payload"
