"""Tests for api.auth.base."""

import time
from typing import Any

import niquests
import pytest
from api.auth.base import (
    AuthConfig,
    BaseAuth,
    _TokenAuth,
    require,
    resolve,
)
from hypothesis import given, settings
from hypothesis import strategies as st

# ---------------------------------------------------------------------------
# resolve
# ---------------------------------------------------------------------------


class _FakeGetenv:
    def __init__(self, mapping: dict[str, str]) -> None:
        self.mapping = mapping
        self.calls: list[str] = []

    def __call__(self, key: str) -> str | None:
        self.calls.append(key)
        return self.mapping.get(key)


def test_resolve_explicit_value_wins_over_env() -> None:
    """GIVEN an explicit value and an env-var that also has a value
    WHEN I call resolve
    THEN the explicit value is returned and getenv is not called.
    """
    getenv = _FakeGetenv({"TOKEN": "env_val"})
    assert resolve("explicit", "TOKEN", getenv=getenv) == "explicit"
    assert getenv.calls == []


def test_resolve_uses_env_when_value_is_empty_string() -> None:
    """GIVEN an empty explicit value and an env-var with a value
    WHEN I call resolve
    THEN the env-var value is returned.
    """
    getenv = _FakeGetenv({"TOKEN": "from_env"})
    assert resolve("", "TOKEN", getenv=getenv) == "from_env"


def test_resolve_uses_env_when_value_is_none() -> None:
    """GIVEN a None explicit value and an env-var with a value
    WHEN I call resolve
    THEN the env-var value is returned.
    """
    getenv = _FakeGetenv({"TOKEN": "from_env"})
    assert resolve(None, "TOKEN", getenv=getenv) == "from_env"


def test_resolve_uses_default_when_env_is_none() -> None:
    """GIVEN an env-var that is unset and a non-empty default
    WHEN I call resolve
    THEN the default is returned.
    """
    getenv = _FakeGetenv({})
    assert resolve(None, "MISSING", default="fallback", getenv=getenv) == "fallback"


def test_resolve_returns_empty_string_when_nothing_is_set() -> None:
    """GIVEN no explicit value, no env-var name, and no default
    WHEN I call resolve
    THEN an empty string is returned.
    """
    assert resolve(None, None, getenv=_FakeGetenv({})) == ""


def test_resolve_distinguishes_empty_env_string_from_unset() -> None:
    """GIVEN an env-var that is set to the empty string
    WHEN I call resolve
    THEN the empty env-var value is returned (not the default).
    """
    getenv = _FakeGetenv({"BLANK": ""})
    assert resolve(None, "BLANK", default="fallback", getenv=getenv) == ""


# ---------------------------------------------------------------------------
# require
# ---------------------------------------------------------------------------


def test_require_returns_value_when_truthy() -> None:
    """GIVEN a non-empty value
    WHEN I call require
    THEN the value is returned unchanged.
    """
    assert require("abc", "token", "Owner") == "abc"


@pytest.mark.parametrize("value", [None, ""])
def test_require_raises_for_falsy(value: str | None) -> None:
    """GIVEN a None or empty value
    WHEN I call require
    THEN ValueError is raised with the field name in the message.
    """
    with pytest.raises(ValueError, match="token"):
        require(value, "token", "Owner")


# ---------------------------------------------------------------------------
# BaseAuth subclass used only in these tests
# ---------------------------------------------------------------------------


class _EchoAuth(BaseAuth):
    def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
        return r


def test_base_auth_stores_config_and_getenv() -> None:
    """GIVEN a BaseAuth constructed with a config and a fake getenv
    WHEN I inspect it
    THEN the config matches and _getenv is the injected callable.
    """
    cfg = AuthConfig(type="test")
    getenv = _FakeGetenv({})
    auth = _EchoAuth(cfg, getenv=getenv)
    assert auth.config is cfg
    assert auth._getenv is getenv


def test_base_auth_resolve_helper_uses_injected_getenv() -> None:
    """GIVEN a BaseAuth with a fake getenv mapping
    WHEN I call _resolve for a name in the mapping
    THEN the mapped value is returned.
    """
    getenv = _FakeGetenv({"X": "y"})
    auth = _EchoAuth(AuthConfig(type="test"), getenv=getenv)
    assert auth._resolve(None, "X") == "y"


# ---------------------------------------------------------------------------
# _TokenAuth lifecycle
# ---------------------------------------------------------------------------


class _FakeSession:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)
        self.posts: list[tuple[str, dict]] = []

    def post(self, url: str, data: dict) -> Any:
        self.posts.append((url, data))
        return self._responses.pop(0)


class _FakeTokenResponse:
    def __init__(self, body: dict, status: int = 200) -> None:
        self._body = body
        self.status_code = status

    def json(self) -> dict:
        return self._body

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"status {self.status_code}")


class _StubTokenAuth(_TokenAuth):
    def __init__(self, *, session, token_url="https://idp/token", extras=None):
        self._token_url = token_url
        self._extras = extras or {}
        self.token_requests: list[dict] = []
        super().__init__(AuthConfig(type="stub"), session=session)

    @property
    def token_url(self) -> str:
        return self._token_url

    def token_request(self) -> dict:
        self.token_requests.append({})
        return {"grant_type": "test", **self._extras}


def _prepared_request() -> niquests.PreparedRequest:
    r = niquests.PreparedRequest()
    r.prepare(method="GET", url="https://api/x", headers={})
    return r


def test_token_auth_attaches_bearer_header() -> None:
    """GIVEN a token auth with a session returning access_token="tok"
    WHEN I call the auth on a PreparedRequest
    THEN the Authorization header is "Bearer tok".
    """
    session = _FakeSession([_FakeTokenResponse({"access_token": "tok", "expires_in": 3600})])
    auth = _StubTokenAuth(session=session)
    r = _prepared_request()
    out = auth(r)
    assert out.headers["Authorization"] == "Bearer tok"


def test_token_auth_caches_token_within_expiry() -> None:
    """GIVEN a token auth whose token lasts 3600 seconds
    WHEN I call the auth twice in a row
    THEN the session receives exactly one POST.
    """
    session = _FakeSession([_FakeTokenResponse({"access_token": "tok", "expires_in": 3600})])
    auth = _StubTokenAuth(session=session)
    auth(_prepared_request())
    auth(_prepared_request())
    assert len(session.posts) == 1


def test_token_auth_refreshes_when_expired() -> None:
    """GIVEN a token auth whose token has expired
    WHEN I call the auth again
    THEN a second POST to the token endpoint is made.
    """
    session = _FakeSession(
        [
            _FakeTokenResponse({"access_token": "a", "expires_in": 3600}),
            _FakeTokenResponse({"access_token": "b", "expires_in": 3600}),
        ]
    )
    auth = _StubTokenAuth(session=session)
    auth(_prepared_request())
    auth._expires_at = time.time() - 1.0
    auth(_prepared_request())
    assert len(session.posts) == 2


def test_token_auth_rejects_response_without_token() -> None:
    """GIVEN a token endpoint that returns no access_token or id_token
    WHEN I call the auth
    THEN RuntimeError is raised.
    """
    session = _FakeSession([_FakeTokenResponse({"expires_in": 3600})])
    auth = _StubTokenAuth(session=session)
    with pytest.raises(RuntimeError, match="No access_token"):
        auth(_prepared_request())


def test_token_auth_raises_when_request_has_no_headers() -> None:
    """GIVEN a PreparedRequest with headers=None
    WHEN I call the auth
    THEN RuntimeError is raised.
    """
    session = _FakeSession([_FakeTokenResponse({"access_token": "tok", "expires_in": 3600})])
    auth = _StubTokenAuth(session=session)
    r = niquests.PreparedRequest()
    r.headers = None
    with pytest.raises(RuntimeError, match="no headers"):
        auth(r)


# ---------------------------------------------------------------------------
# Property tests
# ---------------------------------------------------------------------------


@settings(max_examples=200, deadline=None)
@given(
    explicit=st.one_of(st.none(), st.text(min_size=1)),
    env_val=st.one_of(st.none(), st.text()),
    env_name=st.one_of(st.none(), st.text(min_size=1)),
)
def test_resolve_precedence(
    explicit: str | None, env_val: str | None, env_name: str | None
) -> None:
    """GIVEN an explicit value, an env-var value, and an env-var name
    WHEN I call resolve
    THEN the explicit value wins if truthy,
         else the env value wins if the env name is set and its value is not None,
         else the default (empty) is returned.
    """
    getenv = _FakeGetenv({env_name: env_val} if env_name and env_val is not None else {})
    if explicit:
        expected = explicit
    elif env_name and env_val is not None:
        expected = env_val
    else:
        expected = ""
    assert resolve(explicit, env_name, getenv=getenv) == expected
