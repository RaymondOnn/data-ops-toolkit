"""Tests for api.types.Request."""

from http import HTTPMethod

import pytest
from api.types import Request
from hypothesis import given, settings
from hypothesis import strategies as st


def test_request_default_factories_are_independent() -> None:
    """GIVEN two Request instances with no explicit collections
    WHEN I mutate one instance's params dict
    THEN the other instance's params stay empty.
    """
    a = Request(method=HTTPMethod.GET, path_or_url="/a")
    b = Request(method=HTTPMethod.GET, path_or_url="/b")
    a.params["x"] = 1
    assert b.params == {}


def test_request_is_frozen() -> None:
    """GIVEN a Request instance
    WHEN I try to set its method attribute
    THEN an AttributeError is raised.
    """
    r = Request(method=HTTPMethod.GET, path_or_url="/x")
    with pytest.raises(AttributeError):
        r.method = HTTPMethod.POST  # type: ignore[misc]


def test_with_params_returns_new_instance() -> None:
    """GIVEN a Request with params {"a": 1}
    WHEN I call with_params({"b": 2})
    THEN a new Request is returned with params {"a": 1, "b": 2}.
    """
    original = Request(method=HTTPMethod.GET, path_or_url="/x", params={"a": 1})
    merged = original.with_params({"b": 2})
    assert original is not merged
    assert merged.params == {"a": 1, "b": 2}


def test_with_params_is_right_biased() -> None:
    """GIVEN a Request with param "a" set to 1
    WHEN I merge {"a": 2}
    THEN the merged Request has "a" set to 2.
    """
    original = Request(method=HTTPMethod.GET, path_or_url="/x", params={"a": 1})
    merged = original.with_params({"a": 2})
    assert merged.params["a"] == 2


def test_with_url_clears_params_and_runtime_vars() -> None:
    """GIVEN a Request with params and runtime_vars set
    WHEN I call with_url
    THEN the result has empty params and empty runtime_vars.
    """
    r = Request(
        method=HTTPMethod.GET,
        path_or_url="/x",
        params={"a": 1},
        runtime_vars={"page": 2},
    )
    new_url = "https://other.example.com/y"
    r2 = r.with_url(new_url)
    assert r2.path_or_url == new_url
    assert r2.params == {}
    assert r2.runtime_vars == {}


def test_with_url_preserves_other_fields() -> None:
    """GIVEN a Request with a method and headers set
    WHEN I call with_url
    THEN the method and headers are unchanged.
    """
    headers = {"X-Custom": "v"}
    r = Request(
        method=HTTPMethod.POST,
        path_or_url="/x",
        headers=headers,
        json_body={"k": 1},
    )
    r2 = r.with_url("https://other/y")
    assert r2.method == HTTPMethod.POST
    assert r2.headers == headers
    assert r2.json_body == {"k": 1}


# ---------------------------------------------------------------------------
# Property test
# ---------------------------------------------------------------------------


@settings(max_examples=100, deadline=None)
@given(
    base=st.dictionaries(
        keys=st.text(min_size=1, max_size=5, alphabet="abc"),
        values=st.integers(),
        max_size=5,
    ),
    extra=st.dictionaries(
        keys=st.text(min_size=1, max_size=5, alphabet="abc"),
        values=st.integers(),
        max_size=5,
    ),
)
def test_with_params_contains_all_original_and_extra_keys(
    base: dict[str, int], extra: dict[str, int]
) -> None:
    """GIVEN any two param dicts
    WHEN I merge extra into base
    THEN every key from extra has its extra value
         and every base-only key has its base value.
    """
    r = Request(method=HTTPMethod.GET, path_or_url="/x", params=base)
    merged = r.with_params(extra)
    for k, v in extra.items():
        assert merged.params[k] == v
    for k, v in base.items():
        if k not in extra:
            assert merged.params[k] == v
