"""Tests for api.parse."""

import polars as pl
import pytest
from api.parse import (
    METADATA_KEY_EXCLUSIONS,
    JSONParser,
    ParserType,
    TabularParser,
    infer_records_path,
)
from hypothesis import given, settings
from hypothesis import strategies as st

# ---------------------------------------------------------------------------
# infer_records_path
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "body, expected",
    [
        ([1, 2, 3], None),
        ({"data": [1]}, "data"),
        ({"results": [1]}, "results"),
        ({"items": [1]}, "items"),
        ({"value": [1]}, "value"),
        ({"data": [1], "items": [2]}, "data"),  # candidates checked in order
        ({"foo": [1, 2, 3]}, "foo"),  # structural fallback
        ({"foo": [1], "bar": [1, 2, 3]}, "bar"),  # largest list
        ({"foo": [1], "bar": [1, 2]}, "bar"),  # strictly larger wins
        ({"a": {"b": [1, 2]}}, "a.b"),  # nested dict
        ({"@odata.context": "x", "value": [1]}, "value"),
        ({"@odata.context": "x", "foo": [1, 2]}, "foo"),
        ({"meta": [1, 2], "foo": [1]}, "foo"),  # metadata excluded
        ({"meta": {"data": [1, 2]}}, None),  # metadata skipped, no descent
        ({"other": {"inner": [1, 2]}}, "other.inner"),
        ({}, None),
        ("scalar", None),
        (42, None),
        (None, None),
    ],
)
def test_infer_records_path_matrix(body, expected) -> None:
    """GIVEN a payload body of a known shape
    WHEN I call infer_records_path
    THEN the result matches the expected key (or None).
    """
    assert infer_records_path(body) == expected


def test_infer_records_path_equal_lengths_picks_first() -> None:
    """GIVEN two top-level keys with equal-length lists
    WHEN I call infer_records_path
    THEN the first-encountered key is returned (mutation of > to >= breaks this).
    """
    body = {"foo": [1, 2], "bar": [1, 2]}
    assert infer_records_path(body) == "foo"


def test_infer_records_path_respects_metadata_exclusions() -> None:
    """GIVEN a payload where a metadata key holds the largest list
    WHEN I call infer_records_path
    THEN the metadata key is skipped.
    """
    for meta in METADATA_KEY_EXCLUSIONS:
        body = {meta: [1, 2, 3, 4, 5], "data": [1]}
        assert infer_records_path(body) == "data"


# ---------------------------------------------------------------------------
# JSONParser
# ---------------------------------------------------------------------------


def test_json_parser_with_none_payload_returns_empty() -> None:
    """GIVEN a None payload
    WHEN I parse it
    THEN the result is an empty DataFrame.
    """
    df = JSONParser()(None)
    assert df.is_empty()


def test_json_parser_with_dict_payload_returns_one_row() -> None:
    """GIVEN a dict payload {"a": 1}
    WHEN I parse it
    THEN the result has one row and one column.
    """
    df = JSONParser()({"a": 1})
    assert df.shape == (1, 1)
    assert df["a"][0] == 1


def test_json_parser_with_list_payload_returns_one_row_per_element() -> None:
    """GIVEN a list payload of three items
    WHEN I parse it
    THEN the result has three rows.
    """
    df = JSONParser()([{"a": 1}, {"a": 2}, {"a": 3}])
    assert df.shape[0] == 3


def test_json_parser_with_empty_list_returns_empty() -> None:
    """GIVEN an empty list payload
    WHEN I parse it
    THEN the result is empty.
    """
    df = JSONParser()([])
    assert df.is_empty()


def test_json_parser_with_scalar_payload_wraps_in_value_column() -> None:
    """GIVEN a scalar payload 42
    WHEN I parse it
    THEN the result has one row with column "value" and value 42.
    """
    df = JSONParser()(42)
    assert df.shape == (1, 1)
    assert df.columns == ["value"]
    assert df["value"][0] == 42


def test_json_parser_with_selector_extracts_subtree() -> None:
    """GIVEN a selector that targets body.data and a nested payload
    WHEN I parse it
    THEN the result contains only the selected rows.
    """
    parser = JSONParser(selector="data")
    payload = {"data": [{"a": 1}, {"a": 2}], "meta": {"page": 1}}
    df = parser(payload)
    assert df.shape == (2, 1)


def test_json_parser_with_failing_selector_returns_empty() -> None:
    """GIVEN a selector that does not match the payload
    WHEN I parse it
    THEN the result is empty.
    """
    parser = JSONParser(selector="nonexistent.path")
    df = parser({"a": 1})
    assert df.is_empty()


def test_json_parser_infer_constructs_selector_from_body() -> None:
    """GIVEN a body with a "data" list and JSONParser.infer
    WHEN I apply the inferred parser
    THEN the result matches the direct parse of the "data" subtree.
    """
    body = {"data": [{"a": 1}, {"a": 2}]}
    inferred = JSONParser.infer(body)
    df = inferred(body)
    assert df.shape == (2, 1)


# ---------------------------------------------------------------------------
# TabularParser (non-file paths)
# ---------------------------------------------------------------------------


def test_tabular_parser_with_dict_returns_dataframe() -> None:
    """GIVEN a dict payload
    WHEN I parse with TabularParser
    THEN the result has one row.
    """
    df = TabularParser()({"a": 1, "b": 2})
    assert df.shape == (1, 2)


def test_tabular_parser_with_list_returns_dataframe() -> None:
    """GIVEN a list of two dicts
    WHEN I parse with TabularParser
    THEN the result has two rows.
    """
    df = TabularParser()([{"a": 1}, {"a": 2}])
    assert df.shape == (2, 1)


def test_tabular_parser_with_int_raises_type_error() -> None:
    """GIVEN an integer payload
    WHEN I parse with TabularParser
    THEN a TypeError is raised.
    """
    with pytest.raises(TypeError):
        TabularParser()(42)


# ---------------------------------------------------------------------------
# ParserType registry keys
# ---------------------------------------------------------------------------


def test_parser_type_enum_has_json_tabular_custom() -> None:
    """GIVEN the ParserType enum
    WHEN I read its members
    THEN JSON, TABULAR, and CUSTOM_PYTHON exist with the documented values.
    """
    assert ParserType.JSON.value == "json"
    assert ParserType.TABULAR.value == "tabular"
    assert ParserType.CUSTOM_PYTHON.value == "custom_python"


# ---------------------------------------------------------------------------
# Property test
# ---------------------------------------------------------------------------


@settings(max_examples=100, deadline=None)
@given(
    n=st.integers(min_value=1, max_value=30),
    key=st.sampled_from(["data", "results", "items", "value", "rows"]),
)
def test_infer_records_path_finds_convention_key(n: int, key: str) -> None:
    """GIVEN a body whose only list lives under a conventional record key
    WHEN I call infer_records_path
    THEN the returned key equals that key.
    """
    body = {key: [{"id": i} for i in range(n)]}
    assert infer_records_path(body) == key


@settings(max_examples=50, deadline=None)
@given(
    payload=st.one_of(
        st.lists(st.dictionaries(st.text(min_size=1, max_size=3), st.integers())),
        st.dictionaries(st.text(min_size=1, max_size=3), st.integers()),
    ),
)
def test_json_parser_returns_dataframe_for_any_json(payload) -> None:
    """GIVEN any list or dict payload
    WHEN I parse with the default JSONParser
    THEN the result is a pl.DataFrame.
    """
    df = JSONParser()(payload)
    assert isinstance(df, pl.DataFrame)
