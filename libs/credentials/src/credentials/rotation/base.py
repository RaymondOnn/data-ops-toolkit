"""Rotator interface for self-rotating credentials.

A rotator replaces a credential that does NOT expire, purely for security
hygiene. It is *self-rotating*: it only ever uses the credential it is
rotating, never an admin credential. Anything that cannot be done that way
(e.g. the target requires admin rights to change a password) cannot be fully
automated; leave it out of the engine and alert on its age instead.

Lifecycle driven by the engine
------------------------------
    generate -> (engine writes "<name>__next") -> activate -> verify
             -> (engine promotes to "<name>") -> [grace period] -> revoke_old

``supports_grace``
    True  when old and new credentials are valid at the same time (API keys,
          Snowflake's two key slots). The engine waits ``grace_period_hours``
          and then calls ``revoke_old``.
    False when activating the new credential kills the old one (a single
          Postgres role password). There is no grace period: consumers that
          still hold the old value fail until they re-read the secret, so apps
          must retry once with ``resolve(force=True)`` on auth failure.

Rules for implementers
----------------------
* Never log credentials or put them in exception messages.
* ``generate`` has no side effects on the target, EXCEPT when the target
  issues the credential itself (vendor APIs). Then ``generate`` creates it and
  ``activate`` is a no-op.
* ``activate``, ``revoke_old`` and ``discard`` should be idempotent: the
  engine may call them again during crash recovery.
* Payloads are plain dicts of JSON-serialisable values. Preserve unknown keys
  (``{**current, ...}``) so other consumers of the secret keep working.
* Heavy dependencies (psycopg2, snowflake, requests) must be imported inside
  methods so apps that only read secrets never need them.
"""

from abc import ABC, abstractmethod

_REGISTRY: dict[str, type["SecretRotator"]] = {}


def register_rotator(name: str):
    """Class decorator that registers a rotator under a config name."""

    def decorator(cls: type["SecretRotator"]) -> type["SecretRotator"]:
        if name in _REGISTRY:
            raise ValueError(f"Rotator already registered: {name!r}")
        _REGISTRY[name] = cls
        return cls

    return decorator


def get_rotator(name: str) -> type["SecretRotator"]:
    try:
        return _REGISTRY[name]
    except KeyError:
        raise ValueError(
            f"Unsupported rotator: {name!r}. Registered: {sorted(_REGISTRY)}"
        ) from None


class SecretRotator(ABC):
    supports_grace: bool = False

    @abstractmethod
    def generate(self, current: dict) -> dict:
        """Return the new payload. Must not invalidate ``current``."""

    @abstractmethod
    def activate(self, current: dict, new: dict) -> None:
        """Make ``new`` valid on the target, authenticating with ``current``."""

    @abstractmethod
    def verify(self, payload: dict) -> bool:
        """Lightweight read-only check that ``payload`` works. May raise or return False."""

    def revocation_meta(self, payload: dict) -> dict:
        """Non-sensitive identifiers (key id, slot) needed later by ``revoke_old``.

        Also used by the engine to confirm the store holds the new credential
        before the old one is revoked. Never include passwords or private keys.
        """
        return {}

    @abstractmethod
    def revoke_old(self, active: dict, old_meta: dict) -> None:
        """Invalidate the previous credential, authenticating with ``active``."""

    @abstractmethod
    def discard(self, current: dict, new: dict) -> None:
        """Best-effort removal of a ``new`` credential that never went live."""
