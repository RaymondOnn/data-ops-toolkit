"""Network-free auth strategies: none, bearer, basic, header-key, HMAC."""

import base64
import hashlib
import hmac
import time

import niquests

from .base import AuthConfig, BaseAuth, require, resolve


@BaseAuth.register(["none", "no_auth", "null"])
class NoAuth(BaseAuth):
    def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
        return r


@BaseAuth.register("bearer")
class BearerTokenAuth(BaseAuth):
    def __init__(self, config: AuthConfig):
        super().__init__(config)
        self.token = require(
            resolve(config.token, config.token_env_var),
            "token",
            self.__class__.__name__,
        )

    def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
        if r.headers is None:
            raise RuntimeError("PreparedRequest has no headers")
        r.headers["Authorization"] = f"Bearer {self.token}"
        return r


@BaseAuth.register("basic")
class BasicAuth(BaseAuth):
    def __init__(self, config: AuthConfig):
        super().__init__(config)
        user = resolve(config.username, config.username_env_var)
        password = resolve(config.password, config.password_env_var)
        encoded = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        self._header = f"Basic {encoded}"

    def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
        if r.headers is None:
            raise RuntimeError("PreparedRequest has no headers")
        r.headers["Authorization"] = self._header
        return r


@BaseAuth.register("header_key")
class HeaderKeyAuth(BaseAuth):
    def __init__(self, config: AuthConfig):
        super().__init__(config)
        self.header_name = config.header_name or "X-API-Key"
        self.api_key = require(
            resolve(None, config.key_env_var),
            f"env {config.key_env_var}",
            self.__class__.__name__,
        )

    def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
        if r.headers is None:
            raise RuntimeError("PreparedRequest has no headers")
        r.headers[self.header_name] = self.api_key
        return r


@BaseAuth.register("hmac_signature")
class HMACSignatureAuth(BaseAuth):
    """Signs requests with `HMAC-SHA256(method + path + timestamp)`."""

    def __init__(self, config: AuthConfig):
        super().__init__(config)
        secret = resolve(None, config.secret_env)
        if not secret:
            raise ValueError(f"{self.__class__.__name__} requires '{config.secret_env}' to be set.")
        self._secret = secret.encode("utf-8")

    def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
        if r.headers is None:
            raise RuntimeError("PreparedRequest has no headers")
        timestamp = str(int(time.time()))
        message = f"{r.method}{r.path_url}{timestamp}".encode()
        signature = hmac.new(self._secret, message, hashlib.sha256).hexdigest()
        r.headers["X-Timestamp"] = timestamp
        r.headers["X-Signature"] = signature
        return r
