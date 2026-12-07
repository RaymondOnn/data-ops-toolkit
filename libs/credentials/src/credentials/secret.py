"""Secret wrappers with lazy resolution and TTL-based refresh.

Terminology
-----------
* **Expiring** secret: the credential has a lifetime set by the issuer
  (tokens, short-lived keys). Consumers must re-fetch before it dies.
  Use ``ExpiringSecret``.
* **Rotated** secret: the credential does not expire, but we replace it on a
  schedule for security. Rotation is done by a separate, single-owner job
  (see the rotation package), never by consumers. Consumers only need to
  *pick up* the new value, which ``ExpiringSecret`` also handles via its TTL.

Notes for app developers (this package is shared, so these belong to the app)
-----------------------------------------------------------------------------
* Logging: this package never configures logging. To get masking, add
  ``handler.addFilter(SecretMasker())`` to your *handlers* (not loggers) and
  construct secrets with ``mask=True``.
* Auth failures: the package cannot know which exception your driver raises
  for "bad credentials". Catch it yourself, call ``resolve(force=True)``,
  rebuild the connection and retry ONCE. Do not loop.
* Connection pools: recycle connections (max lifetime / pre-ping) at an
  interval shorter than the rotation grace period, otherwise long-lived
  sessions keep using a credential that is about to be revoked.
* TTL contract: if the secret is rotated by the rotation job, your
  ``ttl_seconds`` must be smaller than that secret's grace period. If you
  raise a TTL, tell whoever owns the rotation config.
"""

import json
import logging
import random
import threading
import time
import urllib.parse
import warnings
from typing import Any

from .log import mask_in_logs
from .provider.provider import SecretProvider

LOG = logging.getLogger(__name__)


class Secret:
    """Lazy secret wrapper that resolves its value only when needed.

    ``str()`` and ``repr()`` never reveal the value; only ``resolve()`` does.
    Nothing stops a caller from logging the result of ``resolve()``, which is
    why ``mask=True`` plus ``SecretMasker`` exists as a safety net.

    Args:
        secret_id: Identifier understood by the provider.
        provider: Where the value is fetched from.
        mask: Register the fetched value(s) with the log masker. Defaults to
            False for backward compatibility; expect this to default to True
            in the next major version.
    """

    def __init__(
        self,
        secret_id: str,
        provider: SecretProvider | None = None,
        mask: bool = False,
    ):
        self.secret_id = secret_id
        self._provider = provider
        self._mask = mask
        self._value: str | None = None

    def _fetch(self) -> str:
        """Fetch from the provider, validate, and optionally register for masking."""
        if not self._provider:
            raise ValueError(f"No provider for secret: {self.secret_id}")
        value = self._provider.get_secret(self.secret_id)
        if not value:
            raise ValueError(f"Corresponding value not found for secret_id: {self.secret_id}")
        if self._mask:
            self._register_for_masking(value)
        return value

    @staticmethod
    def _register_for_masking(value: str) -> None:
        """Mask the raw value and, for JSON dict payloads, each string field.

        Masking only the JSON blob would miss the password when it is logged
        on its own (e.g. inside a connection string).
        """
        mask_in_logs(value)
        try:
            payload = json.loads(value)
        except (ValueError, TypeError):
            return
        if isinstance(payload, dict):
            for field in payload.values():
                if isinstance(field, str):
                    mask_in_logs(field)

    def resolve(self, url_encode: bool = False, force: bool = False) -> str:
        """Return the secret value.

        Args:
            url_encode: Return a URL-encoded copy (the cached value is untouched).
            force: Bypass the cache and re-fetch from the provider.
        """
        if not self._value or force:
            self._value = self._fetch()
        value = self._value
        return urllib.parse.quote_plus(value) if url_encode else value

    def resolve_json(self, force: bool = False) -> dict:
        """Resolve and parse a JSON payload (e.g. {"username": ..., "password": ...})."""
        return json.loads(self.resolve(force=force))

    def __repr__(self) -> str:
        return f"<Secret '{self.secret_id}'>"

    def __str__(self) -> str:
        return "********"


class ExpiringSecret(Secret):
    """Secret that is re-fetched from the provider after a TTL.

    Use for credentials that expire and get reissued, and for any secret that
    is replaced by the rotation job while your app is running.

    ``ttl_seconds`` is a *refresh interval*, not the credential's lifetime.
    For genuinely expiring credentials keep it well below the real expiry.
    Jitter only ever shortens the interval, so the effective maximum age of a
    cached value is ``ttl_seconds`` (useful when reasoning about grace periods).

    Args:
        secret_id: Identifier understood by the provider.
        provider: Where the value is fetched from.
        ttl_seconds: Refresh interval for the cached value.
        mask: See ``Secret``.
    """

    def __init__(
        self,
        secret_id: str,
        provider: SecretProvider | None = None,
        ttl_seconds: int = 3600,
        mask: bool = False,
    ):
        super().__init__(secret_id, provider, mask=mask)
        self.ttl = ttl_seconds
        self._last_fetch: float = 0
        self._lock = threading.Lock()

    def _is_stale(self) -> bool:
        return not self._value or (time.time() - self._last_fetch) >= self.ttl

    def resolve(self, url_encode: bool = False, force: bool = False) -> str:
        # Fast path: cached value is still fresh
        if not force and not self._is_stale():
            return super().resolve(url_encode=url_encode)

        # Slow path: refresh under lock. Re-check inside the lock so threads
        # that queued behind another refresh don't all hit the provider.
        with self._lock:
            if force or self._is_stale():
                self._value = self._fetch()
                # Jitter shortens the interval (never extends it) so that many
                # processes don't refresh at the same instant.
                jitter = self.ttl * 0.1 * random.random()
                self._last_fetch = time.time() - jitter
                LOG.debug(f"Refreshed secret: {self.secret_id}")

        return super().resolve(url_encode=url_encode)

    def update(self, new_value: str | dict[str, Any]) -> None:
        """Write a new value to the provider and invalidate the cache.

        Apps normally should not call this for rotated secrets; rotation is
        owned by a single scheduled job to avoid double rotation.
        """
        if not self._provider:
            raise ValueError(f"No provider for secret: {self.secret_id}")
        self._provider.set_secret(self.secret_id, new_value)
        with self._lock:
            self._value = None
            self._last_fetch = 0


def __getattr__(name: str):
    """Backward-compatible alias for the old class name."""
    if name == "RotatingSecret":
        warnings.warn(
            "RotatingSecret has been renamed ExpiringSecret and will be removed "
            "in the next major version.",
            DeprecationWarning,
            stacklevel=2,
        )
        return ExpiringSecret
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
