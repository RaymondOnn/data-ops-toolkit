"""Self-rotating Snowflake key-pair rotator using the two public-key slots."""

from .base import SecretRotator, register_rotator

_SLOT_COLUMN = {1: "RSA_PUBLIC_KEY", 2: "RSA_PUBLIC_KEY_2"}


@register_rotator("snowflake_keypair_self")
class SnowflakeKeyPairSelfRotator(SecretRotator):
    """Rotate a service user's key pair by authenticating as that user.

    Secret payload must contain: account, user, private_key (PEM, unencrypted)
    and optionally warehouse, role, key_slot (1 or 2, default 1).

    Snowflake keeps two public-key slots, so old and new keys are valid
    together (``supports_grace = True``): the new key goes into the unused
    slot, and after the grace period the old slot is unset.

    IMPORTANT, verify before relying on this: the user must be allowed to run
    ``ALTER USER <itself> SET RSA_PUBLIC_KEY[_2]`` with no admin credential.
    Many accounts only allow that for roles with OWNERSHIP or MODIFY on the
    user. If it fails with a privilege error, this secret cannot be fully
    automated; ask for that single privilege or leave it manual.
    """

    supports_grace = True

    def __init__(self, key_size: int = 2048, login_timeout: int = 30):
        self.key_size = key_size
        self.login_timeout = login_timeout

    @staticmethod
    def _slot(payload: dict) -> int:
        return payload.get("key_slot", 1)

    @staticmethod
    def _der(pem: str) -> bytes:
        from cryptography.hazmat.primitives import serialization

        key = serialization.load_pem_private_key(pem.encode("utf-8"), password=None)
        return key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    @staticmethod
    def _public_body(pem: str) -> str:
        """Base64 body of the public key without BEGIN/END lines, as Snowflake expects."""
        from cryptography.hazmat.primitives import serialization

        key = serialization.load_pem_private_key(pem.encode("utf-8"), password=None)
        pub_pem = (
            key.public_key()
            .public_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            .decode("utf-8")
        )
        return "".join(line for line in pub_pem.splitlines() if not line.startswith("-----"))

    def _connect(self, payload: dict):
        import snowflake.connector

        params = {
            "account": payload["account"],
            "user": payload["user"],
            "private_key": self._der(payload["private_key"]),
            "login_timeout": self.login_timeout,
        }
        for optional in ("warehouse", "role"):
            if payload.get(optional):
                params[optional] = payload[optional]
        return snowflake.connector.connect(**params)

    def _alter(self, auth_payload: dict, user: str, slot: int, value: str | None) -> None:
        column = _SLOT_COLUMN[slot]  # from a fixed allow-list, never from input
        with self._connect(auth_payload) as conn, conn.cursor() as cur:
            if value is None:
                cur.execute(f"ALTER USER IDENTIFIER(%s) UNSET {column}", (user,))
            else:
                cur.execute(f"ALTER USER IDENTIFIER(%s) SET {column} = %s", (user, value))

    def generate(self, current: dict) -> dict:
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric import rsa

        next_slot = 2 if self._slot(current) == 1 else 1
        key = rsa.generate_private_key(public_exponent=65537, key_size=self.key_size)
        pem = key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ).decode("utf-8")
        return {**current, "private_key": pem, "key_slot": next_slot}

    def activate(self, current: dict, new: dict) -> None:
        self._alter(
            current, current["user"], new["key_slot"], self._public_body(new["private_key"])
        )

    def verify(self, payload: dict) -> bool:
        with self._connect(payload) as conn, conn.cursor() as cur:
            cur.execute("SELECT CURRENT_USER()")
            return cur.fetchone()[0].upper() == payload["user"].upper()

    def revocation_meta(self, payload: dict) -> dict:
        return {"key_slot": self._slot(payload)}

    def revoke_old(self, active: dict, old_meta: dict) -> None:
        old_slot = old_meta.get("key_slot")
        if old_slot not in _SLOT_COLUMN or old_slot == self._slot(active):
            return
        self._alter(active, active["user"], old_slot, None)

    def discard(self, current: dict, new: dict) -> None:
        if new.get("key_slot") in _SLOT_COLUMN and new["key_slot"] != self._slot(current):
            self._alter(current, current["user"], new["key_slot"], None)
