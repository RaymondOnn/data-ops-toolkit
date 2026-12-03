"""Auth contracts and shared OAuth2 machinery.

`BaseAuth` registers itself with `ClassRegistry` and declares `api.auth` as
its package path. On the first unknown `.create()` / `.get_class()` call, the
registry imports every module in `api/auth/`, triggering each `@BaseAuth.register`
decorator. New strategy files need no central registration.
"""

import os
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import Any

import msgspec
import niquests
from metaclasses.registry import ClassRegistry


class AuthConfig(msgspec.Struct, kw_only=True):
    """Unified DTO for all auth strategies.

    Fields ending in `_env` name the environment variable consulted when the
    corresponding explicit field is empty. Resolution happens at strategy
    construction, not at request time — misconfiguration fails fast.
    """

    type: str = "none"

    # Static / key
    token: str | None = None
    token_env_var: str | None = "API_TOKEN"
    header_name: str | None = "X-API-Key"
    key_env_var: str | None = "API_KEY"

    # Basic
    username: str | None = None
    username_env_var: str | None = "BASIC_AUTH_USER"
    password: str | None = None
    password_env_var: str | None = "BASIC_AUTH_PASS"

    # OAuth2 / OIDC
    token_url: str | None = None
    scopes: list[str] | None = None
    client_id: str | None = None
    client_id_env: str | None = "CLIENT_ID"
    client_secret: str | None = None
    client_secret_env: str | None = "CLIENT_SECRET"
    refresh_token: str | None = None
    refresh_token_env: str | None = "REFRESH_TOKEN"
    audience: str | None = None
    identity_provider_url: str | None = None

    # JWT bearer
    private_key_path: str | None = None
    private_key_env: str | None = "RSA_PRIVATE_KEY"
    issuer: str | None = None
    subject: str | None = None

    # HMAC
    secret_env: str | None = "HMAC_SECRET"

    # Custom plugin
    class_path: str | None = None
    kwargs: dict[str, Any] = msgspec.field(default_factory=dict)


def resolve(
    value: str | None,
    env_name: str | None,
    *,
    default: str = "",
    getenv: Callable[[str], str | None] = os.getenv,
) -> str:
    """Explicit value → env var → default. Empty strings count as 'not set'."""
    if value:
        return value
    if env_name and (env := getenv(env_name)) is not None:
        return env
    return default


def require(value: str | None, field_name: str, owner: str) -> str:
    if not value:
        raise ValueError(f"{owner} requires '{field_name}'.")
    return value


class BaseAuth(
    ABC,
    ClassRegistry,
    registry_name="AuthRegistry",
    package_paths=["api.auth"],
    auto_key=False,
    instance_cache=False,
):
    """Abstract base for auth strategies.

    Use `BaseAuth.create("<type>", config=cfg)` to instantiate. Registered
    types are the string aliases passed to `@BaseAuth.register(...)`.
    """

    def __init__(
        self,
        config: AuthConfig,
        *,
        getenv: Callable[[str], str | None] = os.getenv,
    ):
        self.config = config
        self._getenv = getenv

    @abstractmethod
    def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
        """Attach credentials to the prepared request; return it mutated."""

    def _resolve(self, value: str | None, env_name: str | None) -> str:
        return resolve(value, env_name, getenv=self._getenv)


class _TokenAuth(BaseAuth, ABC):
    """Shared lifecycle for token-exchange flows (OAuth2, OIDC).

    Owns: cache, refresh-on-expiry, thread-safe exchange, Bearer injection.
    Subclasses implement `token_url` and `token_request()`.

    Concurrency: one `threading.Lock` per instance. N concurrent requests
    trigger exactly one token exchange — critical when the IdP rotates
    refresh tokens (otherwise N-1 workers hit `invalid_grant`). This is
    process-local; multi-process deployments get one token per worker.
    See OAuth2RefreshTokenAuth docstring for the rotation caveat.
    """

    def __init__(
        self,
        config: AuthConfig,
        *,
        getenv: Callable[[str], str | None] = os.getenv,
        session: niquests.Session | None = None,
    ):
        super().__init__(config, getenv=getenv)
        self._token = None
        self._expires_at = 0.0
        self._lock = threading.Lock()
        self._session = session if session is not None else self._make_session()

    # --- hooks ---------------------------------------------------------
    @abstractmethod
    def token_request(self) -> dict[str, Any]:
        """Form-encoded payload for the token endpoint."""

    @property
    @abstractmethod
    def token_url(self) -> str:
        """Resolved token endpoint. Property (not attribute) so OIDC can
        discover lazily without a network call in __init__."""

    def on_token(self, data: dict[str, Any]) -> None:
        """Post-exchange hook. Override for rotation, logging, metrics."""

    def _make_session(self) -> niquests.Session:
        """Test seam — override to inject a fake session."""
        return niquests.Session()

    # --- lifecycle -----------------------------------------------------
    def _ensure_token(self) -> str:
        with self._lock:
            if self._token and time.time() < self._expires_at:
                return self._token

            resp = self._session.post(self.token_url, data=self.token_request())
            resp.raise_for_status()
            data = resp.json()

            token = data.get("access_token") or data.get("id_token")
            if not token:
                raise RuntimeError(f"No access_token from {self.token_url}. Keys: {sorted(data)}")

            self._token = token
            self._expires_at = time.time() + data.get("expires_in", 3600) - 30
            self.on_token(data)
            return token

    def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
        if r.headers is None:
            raise RuntimeError("PreparedRequest has no headers")
        r.headers["Authorization"] = f"Bearer {self._ensure_token()}"
        return r
