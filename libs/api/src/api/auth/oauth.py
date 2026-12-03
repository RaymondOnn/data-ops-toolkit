"""OAuth2 token flows (RFC 6749 + RFC 7523)."""

import time
from pathlib import Path
from typing import Any

import pyjwt as jwt

from .base import AuthConfig, BaseAuth, _TokenAuth, require, resolve


@BaseAuth.register("oauth2_client_credentials")
class OAuth2ClientCredentials(_TokenAuth):
    def __init__(self, config: AuthConfig):
        super().__init__(config)
        self._url = config.token_url
        self._client_id = require(
            resolve(config.client_id, config.client_id_env),
            "client_id",
            self.__class__.__name__,
        )
        self._client_secret = require(
            resolve(config.client_secret, config.client_secret_env),
            "client_secret",
            self.__class__.__name__,
        )
        self._scope = " ".join(config.scopes or [])

    @property
    def token_url(self) -> str:
        return require(self._url, "token_url", self.__class__.__name__)

    def token_request(self) -> dict[str, Any]:
        payload = {
            "grant_type": "client_credentials",
            "client_id": self._client_id,
            "client_secret": self._client_secret,
        }
        if self._scope:
            payload["scope"] = self._scope
        return payload


@BaseAuth.register("oauth2_refresh_token")
class OAuth2RefreshTokenAuth(_TokenAuth):
    """Refresh-token flow.

    Multi-process caveat: if the IdP rotates refresh tokens (issues a new one
    on each use), a multi-worker deployment races — the first refresh wins
    and invalidates the others. Safe for single-process only, unless each
    worker is given a distinct refresh token via environment.
    """

    def __init__(self, config: AuthConfig):
        super().__init__(config)
        self._url = config.token_url
        self._client_id = require(
            resolve(config.client_id, config.client_id_env),
            "client_id",
            self.__class__.__name__,
        )
        self._client_secret = resolve(config.client_secret, config.client_secret_env)
        self._refresh_token = require(
            resolve(config.refresh_token, config.refresh_token_env),
            "refresh_token",
            self.__class__.__name__,
        )
        self._scope = " ".join(config.scopes or [])

    @property
    def token_url(self) -> str:
        return require(self._url, "token_url", self.__class__.__name__)

    def token_request(self) -> dict[str, Any]:
        payload = {
            "grant_type": "refresh_token",
            "refresh_token": self._refresh_token,
            "client_id": self._client_id,
        }
        if self._client_secret:
            payload["client_secret"] = self._client_secret
        if self._scope:
            payload["scope"] = self._scope
        return payload

    def on_token(self, data: dict[str, Any]) -> None:
        if "refresh_token" in data:
            self._refresh_token = data["refresh_token"]


@BaseAuth.register(["oauth2_jwt_bearer", "oauth2_service_account"])
class OAuth2JWTBearerAuth(_TokenAuth):
    """RFC 7523 — sign a JWT assertion, exchange for an access token."""

    def __init__(self, config: AuthConfig):
        super().__init__(config)
        self._url = config.token_url
        self._issuer = require(
            config.issuer or resolve(config.client_id, config.client_id_env),
            "issuer (or client_id)",
            self.__class__.__name__,
        )
        self._audience = config.audience or config.token_url
        self._subject = config.subject
        self._scope = " ".join(config.scopes or [])
        self._key = self._load_private_key(config)

    @staticmethod
    def _load_private_key(config: AuthConfig) -> str:
        key = resolve(None, config.private_key_env)
        if not key and config.private_key_path:
            key = Path(config.private_key_path).read_text()
        if not key:
            raise ValueError(
                "OAuth2JWTBearerAuth requires a private key via "
                "'private_key_env' or 'private_key_path'."
            )
        return key

    @property
    def token_url(self) -> str:
        return require(self._url, "token_url", self.__class__.__name__)

    def token_request(self) -> dict[str, Any]:
        now = int(time.time())
        claims: dict[str, Any] = {
            "iss": self._issuer,
            "aud": self._audience or self.token_url,
            "exp": now + 3600,
            "iat": now,
        }
        if self._subject:
            claims["sub"] = self._subject
        if self._scope:
            claims["scope"] = self._scope

        assertion = jwt.encode(claims, self._key, algorithm="RS256")
        return {
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": assertion,
        }
