"""Tests for api.auth.static."""

import base64
import hashlib
import hmac

import niquests
import pytest
from api.auth.base import AuthConfig
from api.auth.static import (
    BasicAuth,
    BearerTokenAuth,
    HeaderKeyAuth,
    HMACSignatureAuth,
    NoAuth,
)


class _FakeGetenv:
    def __init__(self, mapping: dict[str, str]) -> None:
        self.mapping = mapping

    def __call__(self, key: str) -> str | None:
        return self.mapping.get(key)


def _prepared(method: str = "GET", url: str = "https://api/x") -> niquests.PreparedRequest:
    r = niquests.PreparedRequest()
    r.prepare(method=method, url=url, headers={})
    return r


# ---------------------------------------------------------------------------
# NoAuth
# ---------------------------------------------------------------------------


def test_no_auth_returns_request_unchanged() -> None:
    """GIVEN a PreparedRequest with no Authorization header
    WHEN I call NoAuth
    THEN the same request is returned with no header changes.
    """
    auth = NoAuth(AuthConfig(type="none"))
    r = _prepared()
    out = auth(r)
    assert out is r
    assert "Authorization" not in out.headers


# ---------------------------------------------------------------------------
# BearerTokenAuth
# ---------------------------------------------------------------------------


def test_bearer_with_explicit_token() -> None:
    """GIVEN a bearer config with token="abc"
    WHEN I call the auth
    THEN the Authorization header is "Bearer abc".
    """
    auth = BearerTokenAuth(AuthConfig(type="bearer", token="abc"), getenv=_FakeGetenv({}))
    out = auth(_prepared())
    assert out.headers["Authorization"] == "Bearer abc"


def test_bearer_reads_token_from_env_when_missing() -> None:
    """GIVEN a bearer config without a token and an env that provides one
    WHEN I construct the auth and call it
    THEN the Authorization header uses the env token.
    """
    auth = BearerTokenAuth(
        AuthConfig(type="bearer", token_env_var="MY_TOKEN"),
        getenv=_FakeGetenv({"MY_TOKEN": "env_token"}),
    )
    out = auth(_prepared())
    assert out.headers["Authorization"] == "Bearer env_token"


def test_bearer_raises_when_no_token_source() -> None:
    """GIVEN a bearer config with no token and an empty env
    WHEN I construct the auth
    THEN ValueError is raised.
    """
    with pytest.raises(ValueError, match="token"):
        BearerTokenAuth(
            AuthConfig(type="bearer", token_env_var="MISSING"),
            getenv=_FakeGetenv({}),
        )


def test_bearer_raises_when_request_has_no_headers() -> None:
    """GIVEN a PreparedRequest whose headers are None
    WHEN I call the auth
    THEN RuntimeError is raised.
    """
    auth = BearerTokenAuth(AuthConfig(type="bearer", token="x"), getenv=_FakeGetenv({}))
    r = niquests.PreparedRequest()
    r.headers = None
    with pytest.raises(RuntimeError, match="no headers"):
        auth(r)


# ---------------------------------------------------------------------------
# BasicAuth
# ---------------------------------------------------------------------------


def test_basic_encodes_credentials_to_base64() -> None:
    """GIVEN username="u" and password="p"
    WHEN I call the auth
    THEN the Authorization header is "Basic dTpw" (base64 of "u:p").
    """
    auth = BasicAuth(
        AuthConfig(type="basic", username="u", password="p"),
        getenv=_FakeGetenv({}),
    )
    out = auth(_prepared())
    expected = "Basic " + base64.b64encode(b"u:p").decode("ascii")
    assert out.headers["Authorization"] == expected


def test_basic_handles_empty_password() -> None:
    """GIVEN a username with no password
    WHEN I call the auth
    THEN the header encodes "username:".
    """
    auth = BasicAuth(
        AuthConfig(type="basic", username="u"),
        getenv=_FakeGetenv({}),
    )
    out = auth(_prepared())
    expected = "Basic " + base64.b64encode(b"u:").decode("ascii")
    assert out.headers["Authorization"] == expected


# ---------------------------------------------------------------------------
# HeaderKeyAuth
# ---------------------------------------------------------------------------


def test_header_key_with_default_header_name() -> None:
    """GIVEN a header_key config with no header_name and an env key
    WHEN I call the auth
    THEN the X-API-Key header is set to the env value.
    """
    auth = HeaderKeyAuth(
        AuthConfig(type="header_key", key_env_var="API_KEY"),
        getenv=_FakeGetenv({"API_KEY": "secret"}),
    )
    out = auth(_prepared())
    assert out.headers["X-API-Key"] == "secret"


def test_header_key_with_custom_header_name() -> None:
    """GIVEN a header_key config with header_name="X-Custom"
    WHEN I call the auth
    THEN the X-Custom header is set.
    """
    auth = HeaderKeyAuth(
        AuthConfig(type="header_key", header_name="X-Custom", key_env_var="API_KEY"),
        getenv=_FakeGetenv({"API_KEY": "secret"}),
    )
    out = auth(_prepared())
    assert out.headers["X-Custom"] == "secret"


def test_header_key_raises_when_env_missing() -> None:
    """GIVEN a header_key config whose env variable is unset
    WHEN I construct the auth
    THEN ValueError is raised.
    """
    with pytest.raises(ValueError):
        HeaderKeyAuth(
            AuthConfig(type="header_key", key_env_var="MISSING"),
            getenv=_FakeGetenv({}),
        )


# ---------------------------------------------------------------------------
# HMACSignatureAuth
# ---------------------------------------------------------------------------


def test_hmac_adds_timestamp_and_signature_headers() -> None:
    """GIVEN an HMAC config with a known secret
    WHEN I call the auth
    THEN the request has X-Timestamp and X-Signature headers.
    """
    auth = HMACSignatureAuth(
        AuthConfig(type="hmac_signature", secret_env="HMAC_SECRET"),
        getenv=_FakeGetenv({"HMAC_SECRET": "s3cret"}),
    )
    out = auth(_prepared())
    assert "X-Timestamp" in out.headers
    assert "X-Signature" in out.headers


def test_hmac_signature_matches_expected_algorithm() -> None:
    """GIVEN a known secret and method
    WHEN I call the auth and read the headers
    THEN X-Signature equals HMAC-SHA256(secret, method + path + timestamp).
    """
    secret = "s3cret"
    auth = HMACSignatureAuth(
        AuthConfig(type="hmac_signature", secret_env="HMAC_SECRET"),
        getenv=_FakeGetenv({"HMAC_SECRET": secret}),
    )
    r = _prepared(method="POST", url="https://api/users")
    out = auth(r)
    ts = out.headers["X-Timestamp"]
    message = f"{r.method}{r.path_url}{ts}".encode()
    expected = hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()
    assert out.headers["X-Signature"] == expected


def test_hmac_raises_when_secret_env_missing() -> None:
    """GIVEN an HMAC config whose env variable is unset
    WHEN I construct the auth
    THEN ValueError is raised.
    """
    with pytest.raises(ValueError, match="HMAC_SECRET"):
        HMACSignatureAuth(
            AuthConfig(type="hmac_signature", secret_env="HMAC_SECRET"),
            getenv=_FakeGetenv({}),
        )
