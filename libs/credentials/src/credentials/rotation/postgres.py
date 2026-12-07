"""Self-rotating Postgres rotator (a role changes its own password)."""

import secrets
import string
from contextlib import closing

from .base import SecretRotator, register_rotator

# URL/DSN-safe alphabet: no characters that need quoting or encoding.
_ALPHABET = string.ascii_letters + string.digits + "-_"


@register_rotator("postgres_self")
class PostgresSelfRotator(SecretRotator):
    """Rotate a role's password by connecting as that role.

    Secret payload must contain: host, dbname, username, password
    (and optionally port, default 5432). Other keys are preserved.

    No grace period (``supports_grace = False``): once ALTER ROLE runs, the
    old password stops working for NEW connections. Existing sessions keep
    running. So:
      * apps should retry once with ``resolve(force=True)`` on auth failure,
      * pools should recycle connections regularly,
      * keep consumer TTLs short; they bound how long new connections fail.

    Ops notes:
      * ``ALTER ROLE ... PASSWORD`` sends the password to the server in clear
        text. Use TLS (``sslmode``) and confirm ``log_statement`` does not
        record DDL, otherwise it ends up in the server log.
      * A role is allowed to change its own password, so no admin credential
        is needed. If your DBA has restricted that, this rotator cannot work.
    """

    supports_grace = False

    def __init__(
        self,
        password_length: int = 32,
        connect_timeout: int = 10,
        sslmode: str | None = None,
    ):
        if password_length < 16:
            raise ValueError("password_length must be at least 16")
        self.password_length = password_length
        self.connect_timeout = connect_timeout
        self.sslmode = sslmode

    def _connect(self, payload: dict):
        import psycopg2

        params = {
            "host": payload["host"],
            "port": payload.get("port", 5432),
            "dbname": payload["dbname"],
            "user": payload["username"],
            "password": payload["password"],
            "connect_timeout": self.connect_timeout,
        }
        if self.sslmode:
            params["sslmode"] = self.sslmode
        return psycopg2.connect(**params)

    def generate(self, current: dict) -> dict:
        password = "".join(secrets.choice(_ALPHABET) for _ in range(self.password_length))
        return {**current, "password": password}

    def activate(self, current: dict, new: dict) -> None:
        from psycopg2 import sql

        if new["username"] != current["username"]:
            raise ValueError("A self-rotating role cannot change its username.")
        # closing(): psycopg2's own context manager commits but does NOT close.
        with closing(self._connect(current)) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    sql.SQL("ALTER ROLE {} WITH PASSWORD %s").format(
                        sql.Identifier(current["username"])
                    ),
                    [new["password"]],
                )

    def verify(self, payload: dict) -> bool:
        with closing(self._connect(payload)) as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
            return cur.fetchone()[0] == 1
