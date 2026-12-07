"""Automated rotation of non-expiring secrets.

Importing this package registers the built-in rotators. Their heavy
dependencies (requests, psycopg2, snowflake-connector, cryptography) are
imported lazily inside methods, so only the rotators you actually use need
their libraries installed. Apps that merely read secrets should not import
this package at all.
"""

from . import api, postgres, snowflake  # noqa: F401  (side effect: register rotators)
from .rotation.base import SecretRotator, get_rotator, register_rotator
from .rotation.engine import RotationEngine
from .rotation.state import FileStateStore, ProviderStateStore, StateStore

__all__ = [
    "RotationEngine",
    "SecretRotator",
    "StateStore",
    "FileStateStore",
    "ProviderStateStore",
    "get_rotator",
    "register_rotator",
]
