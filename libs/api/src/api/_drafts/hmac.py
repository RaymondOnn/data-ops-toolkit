# import hashlib
# import hmac
# import os
# import time

# import niquests

# from .base import AuthConfig, BaseAuth


# @BaseAuth.register("hmac_signature")
# class CustomHMACSignatureAuth(BaseAuth):
#     """Cryptographic request signature auth."""

#     def __init__(self, config: AuthConfig):
#         super().__init__(config)
#         self.secret = os.getenv(config.secret_env or "HMAC_SECRET", "").encode("utf-8")

#     def __call__(self, r: niquests.PreparedRequest) -> niquests.PreparedRequest:
#         assert r.headers is not None, "PreparedRequest headers cannot be None"

#         timestamp = str(int(time.time()))
#         message = f"{r.method}{r.path_url}{timestamp}".encode()
#         signature = hmac.new(self.secret, message, hashlib.sha256).hexdigest()

#         r.headers["X-Timestamp"] = timestamp
#         r.headers["X-Signature"] = signature
#         return r
