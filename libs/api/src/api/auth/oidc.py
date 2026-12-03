"""OIDC — client credentials with discovery-based token URL resolution."""

import os
from typing import Any

import niquests

from .base import BaseAuth
from .oauth import OAuth2ClientCredentials


def _default_discovery_fetch(url: str) -> dict:
    resp = niquests.get(url)
    resp.raise_for_status()
    return resp.json()


@BaseAuth.register("oidc")
class OIDCAuth(OAuth2ClientCredentials):
    """Client-credentials flow with lazy endpoint discovery.

    Discovery runs on the first token request, not in __init__ — a network
    outage at construction time doesn't prevent the client from being built.
    Once discovered, the URL is cached for the process lifetime.
    """

    def __init__(self, config, *, getenv=os.getenv, session=None, discovery_fetch=None):
        self._idp_url = config.identity_provider_url
        self._discovery_fetch = discovery_fetch or _default_discovery_fetch
        super().__init__(config, getenv=getenv, session=session)
        self._audience = config.audience

    @property
    def token_url(self) -> str:
        if self._url:
            return self._url
        if not self._idp_url:
            raise ValueError(
                f"{self.__class__.__name__} requires 'token_url' or 'identity_provider_url'."
            )
        discovery_url = f"{self._idp_url.rstrip('/')}/.well-known/openid-configuration"
        resp = niquests.get(discovery_url)
        resp.raise_for_status()
        self._url = resp.json()["token_endpoint"]
        return self._url

    def token_request(self) -> dict[str, Any]:
        payload = super().token_request()
        if self._audience:
            payload["audience"] = self._audience
        return payload
