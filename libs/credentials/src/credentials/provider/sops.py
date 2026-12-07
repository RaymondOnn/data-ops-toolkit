"""SOPS-encrypted file provider (optionally git-synced).

Intended for BOOTSTRAP credentials that rarely change (e.g. the token that
unlocks your live secret store). Do not use it as the live store for rotated
secrets: a rotation would need a commit, push and redeploy before consumers
see it, which defeats full automation.

Requires the ``sops`` binary and an ``.sops.yaml`` creation rule that matches
``file_path`` (re-encryption relies on ``--filename-override``). Verify the
exact flags against your sops version.

Importing this module registers the provider as ``"sops"``.
"""

import json
import logging
import subprocess
import threading
from pathlib import Path
from typing import Any

from .provider import SecretProvider

LOG = logging.getLogger(__name__)


@SecretProvider.register("sops")
class SopsProvider(SecretProvider):
    """Reads and writes keys of a SOPS-encrypted JSON file.

    Plaintext only ever travels through pipes: decryption output is captured
    in memory, and re-encryption receives the plaintext on stdin. Nothing
    secret is placed on a command line, where ``ps`` could see it.

    Args:
        file_path: Encrypted JSON file (absolute, or relative to ``repo_dir``).
        repo_dir: Working directory for sops and git.
        git_sync: If True, ``set_secret`` pulls (rebase) before and
            commits + pushes after. A failure raises and may leave a local
            commit or a dirty tree; the app/ops side must handle that.
        sops_bin: Name or path of the sops executable.
    """

    def __init__(
        self,
        file_path: str,
        repo_dir: str | None = None,
        git_sync: bool = False,
        sops_bin: str = "sops",
    ):
        self.repo_dir = repo_dir
        self.file_path = file_path
        self.git_sync = git_sync
        self.sops_bin = sops_bin
        self._lock = threading.Lock()

    @property
    def _path(self) -> Path:
        path = Path(self.file_path)
        return path if path.is_absolute() or not self.repo_dir else Path(self.repo_dir) / path

    def _run(self, args: list[str], data: bytes | None = None) -> bytes:
        return subprocess.run(
            args, cwd=self.repo_dir, input=data, capture_output=True, check=True
        ).stdout

    def _read_all(self) -> dict:
        out = self._run([self.sops_bin, "--decrypt", "--output-type", "json", str(self._path)])
        return json.loads(out)

    def get_secret(self, secret_id: str) -> str:
        data = self._read_all()
        if secret_id not in data:
            raise ValueError(f"Secret {secret_id} not found")
        value = data[secret_id]
        return value if isinstance(value, str) else json.dumps(value)

    def set_secret(self, secret_id: str, value: Any) -> None:
        # Store JSON objects as real objects so the file stays readable and
        # get_secret round-trips them as JSON strings.
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
                value = parsed if isinstance(parsed, dict) else value
            except ValueError:
                pass

        with self._lock:
            if self.git_sync:
                self._run(["git", "pull", "--rebase"])

            data = self._read_all()
            data[secret_id] = value
            encrypted = self._run(
                [
                    self.sops_bin,
                    "--encrypt",
                    "--filename-override",
                    str(self._path),
                    "--input-type",
                    "json",
                    "--output-type",
                    "json",
                    "/dev/stdin",
                ],
                json.dumps(data).encode("utf-8"),
            )

            tmp = self._path.with_name(self._path.name + ".tmp")
            tmp.write_bytes(encrypted)
            tmp.chmod(0o600)
            tmp.replace(self._path)

            if self.git_sync:
                self._run(["git", "add", str(self._path)])
                self._run(["git", "commit", "-m", f"chore(secrets): update {secret_id}"])
                self._run(["git", "push"])
