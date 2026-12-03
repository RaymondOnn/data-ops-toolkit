"""Tests for api.payload."""

from pathlib import Path

from api.payload import (
    DEFAULT_PAYLOAD_READER,
    BytesPayloadReader,
    JSONPayloadReader,
    SmartPayloadReader,
    StreamPayloadReader,
    payload_size,
)
from hypothesis import given, settings
from hypothesis import strategies as st

from .conftest import FakeResponse, as_response

# ---------------------------------------------------------------------------
# payload_size
# ---------------------------------------------------------------------------


def test_payload_size_of_empty_list_is_zero() -> None:
    """GIVEN an empty list
    WHEN I call payload_size
    THEN the result is 0.
    """
    assert payload_size([]) == 0


def test_payload_size_of_bytes_is_byte_length() -> None:
    """GIVEN a bytes value of length 5
    WHEN I call payload_size
    THEN the result is 5.
    """
    assert payload_size(b"abcde") == 5


def test_payload_size_of_dict_is_top_level_key_count() -> None:
    """GIVEN a dict with two keys
    WHEN I call payload_size
    THEN the result is 2.
    """
    assert payload_size({"a": 1, "b": 2}) == 2


def test_payload_size_of_int_is_zero() -> None:
    """GIVEN an integer
    WHEN I call payload_size
    THEN the result is 0.
    """
    assert payload_size(42) == 0


# ---------------------------------------------------------------------------
# JSONPayloadReader
# ---------------------------------------------------------------------------


def test_json_reader_yields_parsed_body() -> None:
    """GIVEN a fake response whose json() returns {"a": 1}
    WHEN I read the payload
    THEN the reader yields exactly one item: {"a": 1}.
    """

    resp = FakeResponse(json_body={"a": 1})
    items = list(JSONPayloadReader().read(as_response(resp)))
    assert items == [{"a": 1}]


# ---------------------------------------------------------------------------
# BytesPayloadReader
# ---------------------------------------------------------------------------


def test_bytes_reader_yields_content() -> None:
    """GIVEN a fake response with content=b"abc"
    WHEN I read the payload
    THEN the reader yields exactly one item: b"abc".
    """

    resp = FakeResponse(content=b"abc")
    items = list(BytesPayloadReader().read(as_response(resp)))
    assert items == [b"abc"]


# ---------------------------------------------------------------------------
# SmartPayloadReader
# ---------------------------------------------------------------------------


def test_smart_reader_parses_json_when_flag_is_true() -> None:
    """GIVEN a fake response marked JSON with body {"a": 1}
    WHEN I read the payload
    THEN the reader yields the parsed dict.
    """

    resp = FakeResponse(json_body={"a": 1}, is_json=True, content=b"ignored")
    items = list(SmartPayloadReader().read(as_response(resp)))
    assert items == [{"a": 1}]


def test_smart_reader_returns_bytes_when_flag_is_false() -> None:
    """GIVEN a fake response not marked JSON with content b"raw"
    WHEN I read the payload
    THEN the reader yields b"raw".
    """

    resp = FakeResponse(is_json=False, content=b"raw")
    items = list(SmartPayloadReader().read(as_response(resp)))
    assert items == [b"raw"]


def test_default_payload_reader_is_smart_reader() -> None:
    """GIVEN the module-level DEFAULT_PAYLOAD_READER
    WHEN I inspect its type
    THEN it is a SmartPayloadReader instance.
    """
    assert isinstance(DEFAULT_PAYLOAD_READER, SmartPayloadReader)


# ---------------------------------------------------------------------------
# StreamPayloadReader
# ---------------------------------------------------------------------------


def test_stream_reader_writes_bytes_and_yields_path(tmp_path: Path) -> None:
    """GIVEN a stream reader with an output path and a fake response
    WHEN I read the payload
    THEN the file exists with the response content and the reader yields the path.
    """

    output = tmp_path / "out.bin"
    reader = StreamPayloadReader(output_path=str(output), chunk_size=4)
    resp = FakeResponse(content=b"abcdefgh")
    items = list(reader.read(as_response(resp)))
    assert items == [str(output)]
    assert output.read_bytes() == b"abcdefgh"


def test_stream_reader_handles_empty_content(tmp_path: Path) -> None:
    """GIVEN a stream reader and an empty response body
    WHEN I read the payload
    THEN the file is created empty and the reader yields the path.
    """

    output = tmp_path / "empty.bin"
    reader = StreamPayloadReader(output_path=str(output))
    items = list(reader.read(as_response(FakeResponse(content=b""))))
    assert items == [str(output)]
    assert output.read_bytes() == b""


# ---------------------------------------------------------------------------
# Property test
# ---------------------------------------------------------------------------


@settings(max_examples=100, deadline=None)
@given(payload=st.one_of(st.binary(), st.text()))
def test_payload_size_equals_length_for_bytes_and_text(payload: bytes | str) -> None:
    """GIVEN a bytes or str value
    WHEN I call payload_size
    THEN the result equals len(payload).
    """
    assert payload_size(payload) == len(payload)
