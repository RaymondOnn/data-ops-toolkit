"""Self-rotating rotator for vendor APIs where a key can create another key."""

import logging
import time

from .base import SecretRotator, register_rotator

logger = logging.getLogger(__name__)


@register_rotator("generic_api")
class GenericAPIRotator(SecretRotator):
    """Rotate an API key using the key itself.

    Requirements (verify against the vendor before relying on this):
      * the current key may create and delete keys, and
      * the seed secret already contains ``api_key`` and ``key_id``. Without
        ``key_id`` the old key cannot be revoked and will live forever.

    Both keys are valid during the grace period (``supports_grace = True``).
    Set ``grace_period_hours`` above the largest consumer TTL.

    Args:
        base_url: Vendor API root.
        key_name: Prefix for created keys; a timestamp is appended so
            orphaned keys can be traced in the vendor console.
        create_path / verify_path / delete_path: Endpoints. ``delete_path``
            must contain ``{key_id}``.
    """

    supports_grace = True

    def __init__(
        self,
        base_url: str,
        key_name: str = "rotated-key",
        create_path: str = "/v1/api-keys",
        verify_path: str = "/v1/me",
        delete_path: str = "/v1/api-keys/{key_id}",
        timeout: int = 15,
    ):
        self.base_url = base_url.rstrip("/")
        self.key_name = key_name
        self.create_path = create_path
        self.verify_path = verify_path
        self.delete_path = delete_path
        self.timeout = timeout

    @staticmethod
    def _auth(api_key: str) -> dict:
        return {"Authorization": f"Bearer {api_key}"}

    def generate(self, current: dict) -> dict:
        # The vendor issues the key, so creation happens here. A crash between
        # this call and the engine's write-ahead leaves one orphan key; the
        # timestamped name makes it easy to find.
        import requests

        resp = requests.post(
            f"{self.base_url}{self.create_path}",
            headers=self._auth(current["api_key"]),
            json={"name": f"{self.key_name}-{int(time.time())}"},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        data = resp.json()
        return {**current, "api_key": data["secret"], "key_id": data["id"]}

    def activate(self, current: dict, new: dict) -> None:
        """No-op: the key is already live once the vendor created it."""

    def verify(self, payload: dict) -> bool:
        import requests

        resp = requests.get(
            f"{self.base_url}{self.verify_path}",
            headers=self._auth(payload["api_key"]),
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return True

    def revocation_meta(self, payload: dict) -> dict:
        return {"key_id": payload.get("key_id")}

    def _delete(self, key_id: str, auth_key: str) -> None:
        import requests

        resp = requests.delete(
            f"{self.base_url}{self.delete_path.format(key_id=key_id)}",
            headers=self._auth(auth_key),
            timeout=self.timeout,
        )
        if resp.status_code != 404:  # already gone is fine
            resp.raise_for_status()

    def revoke_old(self, active: dict, old_meta: dict) -> None:
        old_id = old_meta.get("key_id")
        if not old_id:
            logger.warning(
                "No key_id recorded for the old key; it cannot be revoked automatically."
            )
            return
        if old_id == active.get("key_id"):
            raise ValueError("Refusing to revoke the currently active key.")
        self._delete(old_id, active["api_key"])

    def discard(self, current: dict, new: dict) -> None:
        if new.get("key_id") and new["key_id"] != current.get("key_id"):
            self._delete(new["key_id"], current["api_key"])
