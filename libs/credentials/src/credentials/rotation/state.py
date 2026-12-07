"""State storage for the rotation engine.

State holds NON-sensitive bookkeeping only: when each secret was last rotated
and the identifiers (key id, slot) needed to revoke the previous credential.

Losing state is not catastrophic for rotation (secrets just become due
immediately) but it IS for revocation: the old credential is never revoked.
Keep state on durable storage that survives restarts (a persistent volume, or
a key in the secret store via ``ProviderStateStore``), never on ephemeral disk.
"""

import json
import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from credentials.provider import SecretProvider


class StateStore(ABC):
    @abstractmethod
    def load(self) -> dict:
        """Return the full state dict ({} if none exists yet)."""

    @abstractmethod
    def save(self, state: dict) -> None:
        """Persist the full state dict atomically."""


class FileStateStore(StateStore):
    """JSON file with atomic replace, so a crash never leaves a torn file."""

    def __init__(self, path: str):
        self.path = Path(path)

    def load(self) -> dict:
        if not self.path.exists():
            return {}
        with self.path.open() as f:
            return json.load(f)

    def save(self, state: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        with tmp.open("w") as f:
            json.dump(state, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(self.path)


class ProviderStateStore(StateStore):
    """Keeps state under one key of a secret provider (e.g. an AWS secret).

    The key must already exist for providers that cannot create secrets
    (``AWSSecretProvider`` uses put_secret_value only). Create it once with ``{}``.
    """

    def __init__(self, provider: "SecretProvider", key: str):
        self.provider = provider
        self.key = key

    def load(self) -> dict:
        try:
            return json.loads(self.provider.get_secret(self.key)) or {}
        except (KeyError, ValueError):
            return {}

    def save(self, state: dict) -> None:
        self.provider.set_secret(self.key, json.dumps(state))
