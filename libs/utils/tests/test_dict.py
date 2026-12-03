from hypothesis import given
from hypothesis import strategies as st
from utils.dict import (
    deep_merge,
    find_keys_by_pattern,
    flatten_dict,
    set_nested_key,
    unflatten_dict,
)


def test_find_keys_by_pattern():
    """GIVEN a nested dictionary containing target keys matching a regex pattern
    WHEN find_keys_by_pattern is invoked with a specific regular expression
    THEN it yields exact dot-notation paths and corresponding values
    """
    data = {"user": {"profile": {"first_name": "Alice", "last_name": "Smith"}}}
    results = list(find_keys_by_pattern(data, r"name$"))

    # Assert exact boundary count and values to catch filter/regex mutations
    assert len(results) == 2
    assert results[0] == ("user.profile.first_name", "Alice")
    assert results[1] == ("user.profile.last_name", "Smith")


def test_set_nested_key_replacement():
    """GIVEN an original nested dictionary and a valid dot-notation path
    WHEN set_nested_key is called with a replacement value
    THEN a new dictionary is returned with the updated value while the original remains unmodified
    """
    original = {"a": {"b": 1}}
    updated = set_nested_key(original, "a.b", new_value=42)

    assert original["a"]["b"] == 1
    assert updated["a"]["b"] == 42


def test_deep_merge_case_insensitive():
    """GIVEN two dictionaries with conflicting casing keys and ignore_case=True
    WHEN deep_merge is called
    THEN keys are merged case-insensitively while preserving base key casing
    """
    base = {"User": {"Name": "Bob"}}
    updates = {"user": {"name": "Charlie", "age": 30}}
    merged = deep_merge(base, updates, ignore_case=True)

    assert merged["User"]["Name"] == "Charlie"
    assert merged["User"]["age"] == 30


@given(
    data=st.dictionaries(
        keys=st.text(alphabet="abcdefghijklmnopqrstuvwxyz", min_size=1, max_size=5),
        values=st.integers(min_value=-100, max_value=100),
        max_size=5,
    )
)
def test_flatten_unflatten_inverse_property(data):
    """GIVEN a randomly generated flat-compatible nested dictionary
    WHEN flatten_dict and unflatten_dict are executed in sequence
    THEN unflatten_dict perfectly negates flatten_dict, resulting in structural equality with the input
    """
    flattened = flatten_dict(data)
    restored = unflatten_dict(flattened)
    assert restored == data


def test_flatten_and_unflatten_explicit_nested_lists():
    """GIVEN a complex nested dictionary containing lists and dictionaries
    WHEN flatten_dict and unflatten_dict are applied sequentially
    THEN the entire container hierarchy and list indices are perfectly inverted and preserved
    """
    original = {"items": [{"id": 1, "tags": ["a", "b"]}]}
    flat = flatten_dict(original)
    restored = unflatten_dict(flat)

    assert restored == original
