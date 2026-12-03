"""Tests for api.auth.oidc."""

from typing import Any

import pytest
from api.auth.base import AuthConfig
from api.auth.oidc import OIDCAuth


class _FakeSession:
    def __init__(self, responses: list[Any]) -> None:
        self.posts: list[tuple[str, dict]] = []
        self._responses = list(responses)

    def post(self, url: str, data: dict) -> Any:
        self.posts.append((url, data))
        return self._responses.pop(0)


class _FakeGetenv:
    def __call__(self, key: str) -> str | None:
        return None


def _oidc_config(**kwargs: Any) -> AuthConfig:
    base = {
        "type": "oidc",
        "identity_provider_url": "https://idp.example.com",
        "client_id": "cid",
        "client_secret": "csecret",
    }
    base.update(kwargs)
    return AuthConfig(**base)


def test_token_url_uses_explicit_when_provided() -> None:
    """GIVEN an OIDC config with both token_url and identity_provider_url
    WHEN I read token_url
    THEN the explicit token_url is returned and no discovery call is made.
    """
    calls: list[str] = []

    def fake_fetch(url: str) -> dict:
        calls.append(url)
        return {"token_endpoint": "https://idp/discovered"}

    auth = OIDCAuth(
        _oidc_config(token_url="https://idp/explicit"),
        session=_FakeSession([]),
        getenv=_FakeGetenv(),
        discovery_fetch=fake_fetch,
    )
    assert auth.token_url == "https://idp/explicit"
    assert calls == []


def test_token_url_discovers_when_explicit_missing() -> None:
    """GIVEN an OIDC config with identity_provider_url and no token_url
    WHEN I read token_url
    THEN discovery is fetched once and its token_endpoint is returned.
    """
    calls: list[str] = []

    def fake_fetch(url: str) -> dict:
        calls.append(url)
        return {"token_endpoint": "https://idp/discovered"}

    auth = OIDCAuth(
        _oidc_config(),
        session=_FakeSession([]),
        getenv=_FakeGetenv(),
        discovery_fetch=fake_fetch,
    )
    assert auth.token_url == "https://idp/discovered"
    assert calls == ["https://idp.example.com/.well-known/openid-configuration"]


def test_token_url_caches_discovery() -> None:
    """GIVEN an OIDC auth that has already discovered
    WHEN I read token_url a second time
    THEN no additional discovery call is made.
    """
    calls: list[str] = []

    def fake_fetch(url: str) -> dict:
        calls.append(url)
        return {"token_endpoint": "https://idp/discovered"}

    auth = OIDCAuth(
        _oidc_config(),
        session=_FakeSession([]),
        getenv=_FakeGetenv(),
        discovery_fetch=fake_fetch,
    )
    _ = auth.token_url
    assert len(calls) == 1


def test_token_url_raises_when_both_sources_missing() -> None:
    """GIVEN an OIDC config with neither token_url nor identity_provider_url
    WHEN I read token_url
    THEN ValueError is raised.
    """
    auth = OIDCAuth(
        _oidc_config(identity_provider_url=None),
        session=_FakeSession([]),
        getenv=_FakeGetenv(),
        discovery_fetch=lambda url: {"token_endpoint": "x"},
    )
    with pytest.raises(ValueError, match=r"token_url.*identity_provider_url"):
        _ = auth.token_url


def test_token_request_includes_audience() -> None:
    """GIVEN an OIDC config with audience
    WHEN I inspect token_request
    THEN the payload contains the audience field.
    """
    auth = OIDCAuth(
        _oidc_config(audience="my-api"),
        session=_FakeSession([]),
        getenv=_FakeGetenv(),
        discovery_fetch=lambda url: {"token_endpoint": "x"},
    )
    assert auth.token_request()["audience"] == "my-api"


def test_token_request_omits_audience_when_absent() -> None:
    """GIVEN an OIDC config without audience
    WHEN I inspect token_request
    THEN the payload does not contain an audience field.
    """
    auth = OIDCAuth(
        _oidc_config(),
        session=_FakeSession([]),
        getenv=_FakeGetenv(),
        discovery_fetch=lambda url: {"token_endpoint": "x"},
    )
    assert "audience" not in auth.token_request()
