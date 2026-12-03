# # auth.py
# import base64
# import os

# import niquests

# from .base import AuthConfig, BaseAuth

# # ============================================================================
# # Auth Strategy Implementations
# # ============================================================================


# @BaseAuth.register(["none", "no_auth", "null"])
# class NoAuth(BaseAuth):
#     """Passthrough authenticator for unauthenticated or public endpoints."""

#     def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
#         return r


# @BaseAuth.register("bearer")
# class BearerTokenAuth(BaseAuth):
#     """Standard Bearer Token authentication."""

#     def __init__(self, config: AuthConfig):
#         super().__init__(config)
#         self.token = config.token or os.getenv(config.token_env_var or "API_TOKEN", "")

#     def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
#         assert r.headers is not None, "PreparedRequest headers cannot be None"
#         r.headers["Authorization"] = f"Bearer {self.token}"
#         return r


# @BaseAuth.register("basic")
# class BasicAuth(BaseAuth):
#     """HTTP Basic Authentication (Username & Password)."""

#     def __init__(self, config: AuthConfig):
#         super().__init__(config)
#         username = config.username or os.getenv(config.username_env_var or "BASIC_AUTH_USER", "")
#         password = config.password or os.getenv(config.password_env_var or "BASIC_AUTH_PASS", "")

#         credentials = f"{username}:{password}".encode()
#         self._auth_header = f"Basic {base64.b64encode(credentials).decode('ascii')}"

#     def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
#         assert r.headers is not None, "PreparedRequest headers cannot be None"
#         r.headers["Authorization"] = self._auth_header
#         return r


# @BaseAuth.register("header_key")
# class HeaderKeyAuth(BaseAuth):
#     """API Key passed via custom header."""

#     def __init__(self, config: AuthConfig):
#         super().__init__(config)
#         self.header_name = config.header_name or "X-API-Key"
#         self.api_key = os.getenv(config.key_env_var or "API_KEY", "")

#     def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
#         assert r.headers is not None, "PreparedRequest headers cannot be None"
#         r.headers[self.header_name] = self.api_key
#         return r
