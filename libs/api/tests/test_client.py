"""Tests for api.client.

The retrier and the niquests Session are injected. No monkeypatch.
"""

from http import HTTPMethod

import niquests
import pytest
from api.client import (
    DEFAULT_HEADERS,
    ClientConfig,
    RESTClient,
    RetryConfig,
    _parse_method,
)
from api.exceptions import APIConnectionFailed, APIResourceNotFound
from hypothesis import given, settings
from hypothesis import strategies as st

from .conftest import (
    FakeResponse,
    FakeSession,
    RecordingHooks,
    RetryOnceThenRaiseRetrier,
    SingleAttemptRetrier,
    as_session,
)


def _client(
    session: FakeSession,
    *,
    hooks: RecordingHooks | None = None,
    retry: RetryConfig | None = None,
    retrier: object | None = None,
) -> RESTClient:
    return RESTClient(
        base_url="https://api.example.com",
        session=as_session(session),
        hooks=hooks if hooks else None,
        retry_config=retry or RetryConfig(max_retries=1, backoff_factor=0.0),
        retrier=retrier or SingleAttemptRetrier(),
    )


# ---------------------------------------------------------------------------
# Config defaults
# ---------------------------------------------------------------------------


def test_retry_config_defaults() -> None:
    """GIVEN a RetryConfig with no overrides
    WHEN I inspect it
    THEN max_retries is 5 and validate_status is True.
    """
    cfg = RetryConfig()
    assert cfg.max_retries == 5
    assert cfg.validate_status is True


def test_client_config_defaults() -> None:
    """GIVEN a ClientConfig with no overrides
    WHEN I inspect it
    THEN timeout is (5.0, 30.0) and verify is True.
    """
    cfg = ClientConfig()
    assert cfg.timeout == (5.0, 30.0)
    assert cfg.verify is True


# ---------------------------------------------------------------------------
# _parse_method
# ---------------------------------------------------------------------------


def test_parse_method_passes_http_method_through() -> None:
    """GIVEN an HTTPMethod.GET value
    WHEN I call _parse_method
    THEN the same HTTPMethod.GET is returned.
    """
    assert _parse_method(HTTPMethod.GET) is HTTPMethod.GET


def test_parse_method_converts_string_case_insensitively() -> None:
    """GIVEN the string "post"
    WHEN I call _parse_method
    THEN HTTPMethod.POST is returned.
    """
    assert _parse_method("post") is HTTPMethod.POST


def test_parse_method_raises_on_invalid_string() -> None:
    """GIVEN the string "INVALID"
    WHEN I call _parse_method
    THEN ValueError is raised.
    """
    with pytest.raises(ValueError, match="Unsupported HTTP method"):
        _parse_method("INVALID")


# ---------------------------------------------------------------------------
# resolve_url_path
# ---------------------------------------------------------------------------


def test_resolve_url_path_with_leading_slash() -> None:
    """GIVEN a path starting with "/"
    WHEN I resolve it
    THEN the result is base_url + path.
    """
    client = _client(FakeSession(FakeResponse()))
    url, _ = client.resolve_url_path("/users")
    assert url == "https://api.example.com/users"


def test_resolve_url_path_without_leading_slash() -> None:
    """GIVEN a path that does not start with "/"
    WHEN I resolve it
    THEN the result is base_url + "/" + path.
    """
    client = _client(FakeSession(FakeResponse()))
    url, _ = client.resolve_url_path("users")
    assert url == "https://api.example.com/users"


def test_resolve_url_path_passes_through_absolute_url() -> None:
    """GIVEN an absolute URL
    WHEN I resolve it
    THEN the URL is returned unchanged.
    """
    client = _client(FakeSession(FakeResponse()))
    url, consumed = client.resolve_url_path("https://other.example.com/x")
    assert url == "https://other.example.com/x"
    assert consumed == set()


def test_resolve_url_path_substitutes_templates() -> None:
    """GIVEN a template path with {user_id}
    WHEN I resolve it with runtime_vars
    THEN the placeholder is replaced and the key is consumed.
    """
    client = _client(FakeSession(FakeResponse()))
    url, consumed = client.resolve_url_path("/users/{user_id}", {"user_id": 42})
    assert url == "https://api.example.com/users/42"
    assert consumed == {"user_id"}


def test_resolve_url_path_raises_on_missing_template() -> None:
    """GIVEN a template path with {user_id}
    WHEN I resolve it without that key
    THEN ValueError is raised.
    """
    client = _client(FakeSession(FakeResponse()))
    with pytest.raises(ValueError, match="Missing path parameter"):
        client.resolve_url_path("/users/{user_id}", {})


# ---------------------------------------------------------------------------
# build_headers
# ---------------------------------------------------------------------------


def test_build_headers_merges_defaults_global_and_endpoint() -> None:
    """GIVEN a client with global headers and an endpoint headers dict
    WHEN I build headers
    THEN defaults, global, and endpoint headers all appear in the result.
    """
    client = RESTClient(
        base_url="https://x",
        headers={"X-Global": "g"},
        session=as_session(FakeSession(FakeResponse())),
        retrier=SingleAttemptRetrier(),
    )
    headers = client.build_headers(
        endpoint_headers={"X-Ep": "e"},
        override_headers={"X-Ov": "o"},
    )
    for key in DEFAULT_HEADERS:
        assert key in headers
    assert headers["X-Global"] == "g"
    assert headers["X-Ep"] == "e"
    assert headers["X-Ov"] == "o"


def test_build_headers_substitutes_templates() -> None:
    """GIVEN an endpoint header "X-User": "{user}"
    WHEN I build headers with runtime_vars {"user": "alice"}
    THEN the header value is "alice".
    """
    client = _client(FakeSession(FakeResponse()))
    headers = client.build_headers(
        endpoint_headers={"X-User": "{user}"},
        runtime_vars={"user": "alice"},
    )
    assert headers["X-User"] == "alice"


def test_build_headers_raises_on_missing_template() -> None:
    """GIVEN an endpoint header with an unfilled placeholder
    WHEN I build headers without that key
    THEN ValueError is raised.
    """
    client = _client(FakeSession(FakeResponse()))
    with pytest.raises(ValueError, match="Missing variable"):
        client.build_headers(endpoint_headers={"X-User": "{user}"})


# ---------------------------------------------------------------------------
# build_params
# ---------------------------------------------------------------------------


def test_build_params_skips_consumed_path_keys() -> None:
    """GIVEN a base param that is also a consumed path key
    WHEN I build params
    THEN that key is excluded.
    """
    client = _client(FakeSession(FakeResponse()))
    params = client.build_params(
        base_params={"id": 1},
        consumed_path_keys={"id"},
    )
    assert "id" not in params


def test_build_params_merges_runtime_vars() -> None:
    """GIVEN runtime_vars with a key not in the path
    WHEN I build params
    THEN the key is included.
    """
    client = _client(FakeSession(FakeResponse()))
    params = client.build_params(runtime_vars={"page": 2})
    assert params["page"] == 2


def test_build_params_pagination_overrides_all() -> None:
    """GIVEN base and pagination dicts sharing key "offset"
    WHEN I build params
    THEN the pagination value wins.
    """
    client = _client(FakeSession(FakeResponse()))
    params = client.build_params(
        base_params={"offset": 0},
        pagination_params={"offset": 100},
    )
    assert params["offset"] == 100


def test_build_params_substitutes_templates() -> None:
    """GIVEN a base param template "q": "{term}"
    WHEN I build params with runtime_vars {"term": "x"}
    THEN the result q is "x".
    """
    client = _client(FakeSession(FakeResponse()))
    params = client.build_params(base_params={"q": "{term}"}, runtime_vars={"term": "x"})
    assert params["q"] == "x"


# ---------------------------------------------------------------------------
# request: happy path, hooks, validation, failures
# ---------------------------------------------------------------------------


def test_request_returns_response_on_200() -> None:
    """GIVEN a session returning 200
    WHEN I call get
    THEN the returned response has status 200.
    """
    resp = FakeResponse(status_code=200)
    client = _client(FakeSession(resp))
    out = client.get("/users")
    assert out is resp
    assert out.status_code == 200


def test_request_calls_on_request_and_on_response(
    recording_hooks: RecordingHooks,
) -> None:
    """GIVEN a client with recording hooks
    WHEN I call get successfully
    THEN on_request fires before on_response.
    """
    resp = FakeResponse(status_code=200)
    client = _client(FakeSession(resp), hooks=recording_hooks)
    client.get("/users")
    names = [n for n, _ in recording_hooks.events]
    assert names == ["request", "response"]


def test_request_raises_and_closes_response_on_4xx_by_default() -> None:
    """GIVEN a session returning 404 and validate_status=True
    WHEN I call get
    THEN the response is closed and APIResourceNotFound propagates.
    """
    resp = FakeResponse(status_code=404)
    client = _client(FakeSession(resp))
    with pytest.raises(APIResourceNotFound):
        client.get("/users")
    assert resp.closed is True


def test_request_returns_response_on_4xx_when_validate_status_is_false() -> None:
    """GIVEN a session returning 404 and validate_status=False
    WHEN I call get
    THEN the 404 response is returned without raising.
    """
    resp = FakeResponse(status_code=404)
    client = _client(FakeSession(resp), retry=RetryConfig(max_retries=1, validate_status=False))
    out = client.get("/users")
    assert out.status_code == 404


def test_request_wraps_network_error_in_api_connection_error(
    recording_hooks: RecordingHooks,
) -> None:
    """GIVEN a session that raises niquests.RequestException
    WHEN I call get
    THEN an APIConnectionFailed is raised and on_retry fires.
    """

    def fail():
        raise niquests.RequestException("boom")

    client = _client(FakeSession(fail), hooks=recording_hooks)
    with pytest.raises(APIConnectionFailed):
        client.get("/users")
    retries = [e for e in recording_hooks.events if e[0] == "retry"]
    assert len(retries) == 1


def test_request_passes_stream_flag_to_session() -> None:
    """GIVEN stream=True
    WHEN I call get
    THEN the session receives stream=True.
    """
    session = FakeSession(FakeResponse())
    client = _client(session)
    client.get("/users", stream=True)
    assert session.requests[0]["stream"] is True


def test_request_passes_per_request_auth() -> None:
    """GIVEN auth=object() at request time
    WHEN I call get
    THEN the session receives that auth object.
    """
    session = FakeSession(FakeResponse())
    client = _client(session)
    token = object()
    client.get("/users", auth=token)
    assert session.requests[0]["auth"] is token


def test_request_with_retry_then_failure_still_raises(
    recording_hooks: RecordingHooks,
) -> None:
    """GIVEN a retrier that yields two attempts and a session that always fails
    WHEN I call get
    THEN APIConnectionFailed propagates after the retrier exhausts.
    """

    def fail():
        raise niquests.RequestException("boom")

    client = _client(
        FakeSession(fail),
        hooks=recording_hooks,
        retrier=RetryOnceThenRaiseRetrier(),
    )
    with pytest.raises(APIConnectionFailed):
        client.get("/users")


# ---------------------------------------------------------------------------
# download_file
# ---------------------------------------------------------------------------


def test_download_file_writes_bytes_to_disk(tmp_path) -> None:
    """GIVEN a session returning a 4-byte body
    WHEN I call download_file
    THEN the destination file contains those bytes.
    """
    resp = FakeResponse(status_code=200, content=b"data")
    client = _client(FakeSession(resp))
    out = tmp_path / "out.bin"
    returned = client.download_file("/download", str(out))
    assert returned == str(out)
    assert out.read_bytes() == b"data"


# ---------------------------------------------------------------------------
# send
# ---------------------------------------------------------------------------


def test_send_unpacks_request_and_calls_request() -> None:
    """GIVEN a Request with method, path, params, headers, and body
    WHEN I call send
    THEN the session receives the same method and URL.
    """
    from api.types import Request

    session = FakeSession(FakeResponse(status_code=200))
    client = _client(session)
    req = Request(
        method=HTTPMethod.POST,
        path_or_url="/items",
        params={"a": 1},
        json_body={"x": 1},
        headers={"H": "v"},
    )
    client.send(req)
    sent = session.requests[0]
    assert sent["method"] == "POST"
    assert sent["url"].endswith("/items")
    assert sent["json"] == {"x": 1}
    assert sent["headers"]["H"] == "v"


# ---------------------------------------------------------------------------
# Property test
# ---------------------------------------------------------------------------


@settings(max_examples=50, deadline=None)
@given(
    path=st.text(
        min_size=1, max_size=10, alphabet=st.characters(min_codepoint=97, max_codepoint=122)
    ),
    query=st.text(
        min_size=1, max_size=10, alphabet=st.characters(min_codepoint=48, max_codepoint=57)
    ),
)
def test_build_params_preserves_non_template_base_keys(path: str, query: str) -> None:
    """GIVEN a base param key "q" with a non-template value
    WHEN I build params without pagination
    THEN the result contains that key unchanged.
    """
    client = RESTClient(
        base_url="https://x",
        session=as_session(FakeSession(FakeResponse())),
        retrier=SingleAttemptRetrier(),
    )
    base = {"q": query, "path": path}
    out = client.build_params(base_params=base)
    assert out["q"] == query
    assert out["path"] == path
