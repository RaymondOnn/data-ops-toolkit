"""DotEnv provider for LOCAL DEVELOPMENT ONLY.

No encryption, no versioning, and consumers need a restart to see changes
made by other processes. The package does not read ``APP_ENV`` (it can't know
your conventions); instead the app must opt in explicitly, so choosing it for
production is a visible, reviewable decision::

    provider = DotEnvProvider(".env", allow_dotenv=True)

Each secret is ONE variable named exactly like ``secret_id``; JSON payloads
are stored as a JSON string, the same shape the other providers return.

Importing this module registers the provider as ``"dotenv"``.
"""

import json
import tempfile
import threading
from pathlib import Path
from typing import Any

from dotenv import dotenv_values, set_key

from .provider import SecretProvider


@SecretProvider.register("dotenv")
class DotEnvProvider(SecretProvider):
    def __init__(self, env_path: str, allow_dotenv: bool = False):
        if not allow_dotenv:
            raise RuntimeError(
                "DotEnvProvider is for local development only. "
                "Pass allow_dotenv=True explicitly to use it."
            )
        self.env_path = Path(env_path)
        self._lock = threading.Lock()

    def get_secret(self, secret_id: str) -> str:
        value = dotenv_values(self.env_path).get(secret_id)
        if not value:
            raise ValueError(f"Secret {secret_id} not found")
        return value

    def set_secret(self, secret_id: str, value: Any) -> None:
        text = json.dumps(value) if isinstance(value, dict) else str(value)
        directory = self.env_path.parent

        with self._lock:
            # Edit a private copy, then atomically replace, so readers never
            # see a half-written file.
            with tempfile.NamedTemporaryFile("w", dir=directory, delete=False) as tf:
                temp_path = Path(tf.name)
                if self.env_path.exists():
                    with self.env_path.open() as orig:
                        tf.write(orig.read())
            try:
                set_key(temp_path, secret_id, text)
                temp_path.chmod(0o600)
                temp_path.replace(self.env_path)
            except Exception:
                if temp_path.exists():
                    temp_path.unlink()
                raise
