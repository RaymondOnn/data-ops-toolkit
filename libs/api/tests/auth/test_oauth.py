"""Tests for api.auth.oauth."""

from typing import Any

import pytest
from api.auth.base import AuthConfig
from api.auth.oauth import (
    OAuth2ClientCredentials,
    OAuth2JWTBearerAuth,
    OAuth2RefreshTokenAuth,
)
from hypothesis import given, settings
from hypothesis import strategies as st


class _FakeSession:
    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)
        self.posts: list[tuple[str, dict]] = []

    def post(self, url: str, data: dict) -> Any:
        self.posts.append((url, data))
        return self._responses.pop(0)


class _FakeTokenResponse:
    def __init__(self, body: dict) -> None:
        self._body = body

    def json(self) -> dict:
        return self._body

    def raise_for_status(self) -> None:
        return None


class _FakeGetenv:
    def __init__(self, mapping: dict[str, str]) -> None:
        self.mapping = mapping

    def __call__(self, key: str) -> str | None:
        return self.mapping.get(key)


# ---------------------------------------------------------------------------
# OAuth2ClientCredentials
# ---------------------------------------------------------------------------


def _client_creds_config(**kwargs: Any) -> AuthConfig:
    base = {
        "type": "oauth2_client_credentials",
        "token_url": "https://idp/token",
        "client_id": "cid",
        "client_secret": "csecret",
    }
    base.update(kwargs)
    return AuthConfig(**base)


def test_client_credentials_constructs_with_explicit_values() -> None:
    """GIVEN explicit client_id and client_secret
    WHEN I construct OAuth2ClientCredentials
    THEN no error is raised and the token_url is the configured URL.
    """
    session = _FakeSession([])
    auth = OAuth2ClientCredentials(_client_creds_config(), session=session)
    assert auth.token_url == "https://idp/token"


def test_client_credentials_raises_when_client_id_missing() -> None:
    """GIVEN a config with no client_id and no env value
    WHEN I construct the auth
    THEN ValueError is raised for client_id.
    """
    cfg = _client_creds_config(client_id=None)
    with pytest.raises(ValueError, match="client_id"):
        OAuth2ClientCredentials(cfg, session=_FakeSession([]), getenv=_FakeGetenv({}))


def test_client_credentials_raises_when_client_secret_missing() -> None:
    """GIVEN a config with no client_secret and no env value
    WHEN I construct the auth
    THEN ValueError is raised for client_secret.
    """
    cfg = _client_creds_config(client_secret=None)
    with pytest.raises(ValueError, match="client_secret"):
        OAuth2ClientCredentials(cfg, session=_FakeSession([]), getenv=_FakeGetenv({}))


def test_client_credentials_token_request_shape() -> None:
    """GIVEN explicit client_id and client_secret with no scopes
    WHEN I inspect token_request()
    THEN the dict contains grant_type, client_id, client_secret and no scope.
    """
    session = _FakeSession([])
    auth = OAuth2ClientCredentials(_client_creds_config(), session=session)
    req = auth.token_request()
    assert req == {
        "grant_type": "client_credentials",
        "client_id": "cid",
        "client_secret": "csecret",
    }


def test_client_credentials_token_request_includes_scope() -> None:
    """GIVEN scopes ["a", "b"]
    WHEN I inspect token_request()
    THEN the scope is the space-joined string "a b".
    """
    session = _FakeSession([])
    auth = OAuth2ClientCredentials(_client_creds_config(scopes=["a", "b"]), session=session)
    assert auth.token_request()["scope"] == "a b"


def test_client_credentials_token_url_raises_when_missing() -> None:
    """GIVEN a config with token_url=None
    WHEN I access token_url
    THEN ValueError is raised.
    """
    cfg = _client_creds_config(token_url=None)
    auth = OAuth2ClientCredentials(cfg, session=_FakeSession([]))
    with pytest.raises(ValueError, match="token_url"):
        _ = auth.token_url


# ---------------------------------------------------------------------------
# OAuth2RefreshTokenAuth
# ---------------------------------------------------------------------------


def _refresh_config(**kwargs: Any) -> AuthConfig:
    base = {
        "type": "oauth2_refresh_token",
        "token_url": "https://idp/token",
        "client_id": "cid",
        "refresh_token": "rt",
    }
    base.update(kwargs)
    return AuthConfig(**base)


def test_refresh_token_request_shape_minimal() -> None:
    """GIVEN a refresh-token config with no client_secret and no scopes
    WHEN I inspect token_request()
    THEN it contains grant_type, refresh_token, and client_id, but no client_secret and no scope.
    """
    auth = OAuth2RefreshTokenAuth(_refresh_config(), session=_FakeSession([]))
    req = auth.token_request()
    assert req == {
        "grant_type": "refresh_token",
        "refresh_token": "rt",
        "client_id": "cid",
    }


def test_refresh_token_request_includes_secret_and_scope_when_set() -> None:
    """GIVEN a refresh config with client_secret and scopes
    WHEN I inspect token_request()
    THEN both fields appear with the expected values.
    """
    auth = OAuth2RefreshTokenAuth(
        _refresh_config(client_secret="csecret", scopes=["x"]),
        session=_FakeSession([]),
    )
    req = auth.token_request()
    assert req["client_secret"] == "csecret"
    assert req["scope"] == "x"


def test_refresh_token_requires_refresh_token() -> None:
    """GIVEN a refresh config with no refresh_token
    WHEN I construct the auth
    THEN ValueError is raised.
    """
    cfg = _refresh_config(refresh_token=None)
    with pytest.raises(ValueError, match="refresh_token"):
        OAuth2RefreshTokenAuth(cfg, session=_FakeSession([]), getenv=_FakeGetenv({}))


def test_refresh_token_rotation_updates_stored_token() -> None:
    """GIVEN a token response that includes a new refresh_token
    WHEN on_token runs
    THEN the next token_request uses the rotated refresh_token.
    """
    auth = OAuth2RefreshTokenAuth(_refresh_config(), session=_FakeSession([]))
    auth.on_token({"refresh_token": "rotated"})
    assert auth.token_request()["refresh_token"] == "rotated"


def test_refresh_token_no_rotation_keeps_original() -> None:
    """GIVEN a token response with no refresh_token field
    WHEN on_token runs
    THEN the original refresh_token is still in use.
    """
    auth = OAuth2RefreshTokenAuth(_refresh_config(), session=_FakeSession([]))
    auth.on_token({"access_token": "x"})
    assert auth.token_request()["refresh_token"] == "rt"


# ---------------------------------------------------------------------------
# OAuth2JWTBearerAuth
# ---------------------------------------------------------------------------


def _jwt_config(**kwargs: Any) -> AuthConfig:
    base = {
        "type": "oauth2_jwt_bearer",
        "token_url": "https://idp/token",
        "issuer": "service@example",
        "audience": "https://api",
        "private_key_env": "PRIVATE_KEY",
    }
    base.update(kwargs)
    return AuthConfig(**base)


def test_jwt_bearer_loads_key_from_env() -> None:
    """GIVEN a config whose private_key_env points to a fake env value
    WHEN I construct the auth
    THEN no error is raised.
    """
    pem = "-----BEGIN PRIVATE KEY-----\nFAKE\n-----END PRIVATE KEY-----"
    getenv = _FakeGetenv({"PRIVATE_KEY": pem})
    OAuth2JWTBearerAuth(_jwt_config(), session=_FakeSession([]), getenv=getenv)


def test_jwt_bearer_raises_when_no_key_source() -> None:
    """GIVEN a config with no private_key_env value and no private_key_path
    WHEN I construct the auth
    THEN ValueError is raised.
    """
    cfg = _jwt_config(private_key_env="MISSING")
    with pytest.raises(ValueError, match="private key"):
        OAuth2JWTBearerAuth(cfg, session=_FakeSession([]), getenv=_FakeGetenv({}))


def test_jwt_bearer_raises_when_issuer_missing() -> None:
    """GIVEN a JWT config with no issuer and no client_id
    WHEN I construct the auth
    THEN ValueError is raised for issuer.
    """
    pem = "key"
    cfg = _jwt_config(issuer=None, client_id=None)
    with pytest.raises(ValueError, match="issuer"):
        OAuth2JWTBearerAuth(cfg, session=_FakeSession([]), getenv=_FakeGetenv({"PRIVATE_KEY": pem}))


# ---------------------------------------------------------------------------
# Property test
# ---------------------------------------------------------------------------


@settings(max_examples=50, deadline=None)
@given(
    client_id=st.text(min_size=1, max_size=10, alphabet="abc"),
    secret=st.text(min_size=1, max_size=10, alphabet="xyz"),
    scopes=st.lists(
        st.text(min_size=1, max_size=5, alphabet="abc"),
        max_size=3,
    ),
)
def test_client_credentials_payload_includes_all_provided(
    client_id: str, secret: str, scopes: list[str]
) -> None:
    """GIVEN any non-empty client_id, secret, and scopes
    WHEN I inspect token_request()
    THEN the fields are unchanged except scopes which are joined with spaces.
    """
    cfg = _client_creds_config(client_id=client_id, client_secret=secret, scopes=scopes or None)
    auth = OAuth2ClientCredentials(cfg, session=_FakeSession([]), getenv=_FakeGetenv({}))
    req = auth.token_request()
    assert req["client_id"] == client_id
    assert req["client_secret"] == secret
    if scopes:
        assert req["scope"] == " ".join(scopes)
    else:
        assert "scope" not in req
