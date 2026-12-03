"""Tests for api.config.EndpointSpec and PluginConfig."""

from http import HTTPMethod

from api.config import EndpointSpec, PluginConfig
from hypothesis import given, settings
from hypothesis import strategies as st


def test_endpoint_spec_minimal_has_defaults() -> None:
    """GIVEN an EndpointSpec built with only a path
    WHEN I inspect its fields
    THEN method is GET and all collection fields are empty.
    """
    spec = EndpointSpec(path="/users")
    assert spec.method == HTTPMethod.GET
    assert spec.headers == {}
    assert spec.params == {}
    assert spec.paginator is None
    assert spec.payload_reader is None
    assert spec.parser is None


def test_to_request_uses_spec_method_by_default() -> None:
    """GIVEN an EndpointSpec with method POST
    WHEN I call to_request with no method override
    THEN the Request uses POST.
    """
    spec = EndpointSpec(path="/x", method=HTTPMethod.POST)
    req = spec.to_request()
    assert req.method == HTTPMethod.POST


def test_to_request_override_method_wins() -> None:
    """GIVEN an EndpointSpec with method POST
    WHEN I call to_request with method PUT
    THEN the Request uses PUT.
    """
    spec = EndpointSpec(path="/x", method=HTTPMethod.POST)
    req = spec.to_request(method=HTTPMethod.PUT)
    assert req.method == HTTPMethod.PUT


def test_to_request_merges_headers_right_biased() -> None:
    """GIVEN an EndpointSpec with header "X-A": "1"
    WHEN I call to_request with headers {"X-A": "2"}
    THEN the Request header "X-A" is "2".
    """
    spec = EndpointSpec(path="/x", headers={"X-A": "1"})
    req = spec.to_request(headers={"X-A": "2"})
    assert req.headers["X-A"] == "2"


def test_to_request_merges_params_right_biased() -> None:
    """GIVEN an EndpointSpec with param "q": "a"
    WHEN I call to_request with params {"q": "b"}
    THEN the Request param "q" is "b".
    """
    spec = EndpointSpec(path="/x", params={"q": "a"})
    req = spec.to_request(params={"q": "b"})
    assert req.params["q"] == "b"


def test_to_request_records_json_body_and_runtime_vars() -> None:
    """GIVEN an EndpointSpec
    WHEN I call to_request with json_body and runtime_vars
    THEN the Request carries both values.
    """
    spec = EndpointSpec(path="/x")
    req = spec.to_request(json_body={"k": 1}, runtime_vars={"page": 3})
    assert req.json_body == {"k": 1}
    assert req.runtime_vars == {"page": 3}


def test_plugin_config_defaults_to_auto() -> None:
    """GIVEN a PluginConfig built with no arguments
    WHEN I inspect it
    THEN type is "auto" and kwargs is empty.
    """
    cfg = PluginConfig()
    assert cfg.type == "auto"
    assert cfg.class_path is None
    assert cfg.kwargs == {}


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
def test_to_request_params_merge_is_right_biased(
    base: dict[str, int], extra: dict[str, int]
) -> None:
    """GIVEN any base and extra param dicts
    WHEN I call to_request with the extra dict
    THEN every key from extra has its extra value
         and every base-only key has its base value.
    """
    spec = EndpointSpec(path="/x", params=base)
    req = spec.to_request(params=extra)
    for k, v in extra.items():
        assert req.params[k] == v
    for k, v in base.items():
        if k not in extra:
            assert req.params[k] == v
