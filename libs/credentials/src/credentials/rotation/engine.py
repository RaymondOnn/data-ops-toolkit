"""Rotation engine: automatically replaces non-expiring credentials.

Deployment notes (these belong to ops / the app side, not to this package)
--------------------------------------------------------------------------
* ONE owner, ONE scheduler. Run ``run_all()`` from a single scheduled job
  (cron, k8s CronJob with ``concurrencyPolicy: Forbid``). Apps are consumers
  only and must never import or run the engine. ``lock_path`` protects
  against overlapping runs on ONE host; it does not help across hosts.
* Alert on a non-zero exit (``run_all`` raises if any secret failed) and pass
  ``on_failure`` if you want a Slack/PagerDuty hook per secret.
* TTL contract: for rotators with a grace period, every secret needs
  ``max_consumer_ttl_seconds`` = the largest ``ExpiringSecret`` TTL among ALL
  apps reading it. The engine refuses to start unless the grace period is
  longer. Aim for 2x. Raising an app's TTL means updating this config.
* No-grace targets (Postgres): existing consumers fail on new connections
  until they re-read the secret. Apps must retry once with
  ``resolve(force=True)``.
* State (``StateStore``) must be durable, or old credentials never get revoked.
* Pending slot: the engine writes ``"<name>__next"`` to the same provider as a
  write-ahead copy of the new credential. Providers that cannot create secrets
  (AWS Secrets Manager here) need that secret created once with ``{}``.
* Do not use this engine to rotate the provider's own bootstrap credentials.
* Secrets must be JSON objects. Plain-string secrets are not supported.

Config example
--------------
    secrets = [
        {"name": "prod/analytics-db", "rotator": "postgres_self", "rotation_days": 30},
        {"name": "prod/vendor-etl", "rotator": "generic_api",
         "params": {"base_url": "https://vendor.com", "key_name": "etl"},
         "rotation_days": 30, "grace_period_hours": 24,
         "max_consumer_ttl_seconds": 3600},
    ]
    RotationEngine(provider, FileStateStore("/var/lib/rotation/state.json"),
                   secrets, lock_path="/var/lib/rotation/run.lock").run_all()

Order of operations (crash-safe)
--------------------------------
    generate -> mask -> write "<name>__next" -> activate -> verify
    -> (grace rotators) save pending revocation -> promote "<name>"
    -> clear "<name>__next" -> save state
A crash anywhere leaves "<name>__next" behind; the next run (or the failure
handler of the same run) calls ``_recover`` to finish or roll back safely.
"""

import json
import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

from credentials.log import mask_in_logs

from .base import SecretRotator, get_rotator
from .state import StateStore

if TYPE_CHECKING:
    from credentials.provider import SecretProvider

logger = logging.getLogger(__name__)

NEXT_SUFFIX = "__next"
DAY = 86400


def next_key(name: str) -> str:
    return f"{name}{NEXT_SUFFIX}"


class RotationEngine:
    def __init__(
        self,
        provider: "SecretProvider",
        state_store: StateStore,
        secrets: list[dict],
        lock_path: str | None = None,
        on_failure: Callable[[str, Exception], None] | None = None,
        clock: Callable[[], float] = time.time,
    ):
        self.provider = provider
        self.state_store = state_store
        self.secrets = secrets
        self.lock_path = lock_path
        self.on_failure = on_failure
        self._clock = clock
        self.state: dict[str, dict[str, Any]] = {}
        self._rotators: dict[str, SecretRotator] = {}
        self._build_rotators()

    # ------------------------------------------------------------------ setup
    def _build_rotators(self) -> None:
        seen: set[str] = set()
        for cfg in self.secrets:
            name = cfg.get("name")
            if not name or name in seen:
                raise ValueError(f"Secret names must be present and unique: {name!r}")
            seen.add(name)

            rotator = get_rotator(cfg["rotator"])(**cfg.get("params", {}))
            rotation_seconds = cfg.get("rotation_days", 30) * DAY
            if rotation_seconds <= 0:
                raise ValueError(f"[{name}] rotation_days must be positive")

            if rotator.supports_grace:
                ttl = cfg.get("max_consumer_ttl_seconds")
                if ttl is None:
                    raise ValueError(
                        f"[{name}] max_consumer_ttl_seconds is required for rotators with a grace period"
                    )
                grace = cfg.get("grace_period_hours", 24) * 3600
                if grace <= ttl:
                    raise ValueError(
                        f"[{name}] grace period ({grace}s) must exceed the largest consumer TTL ({ttl}s)"
                    )
                if grace >= rotation_seconds:
                    raise ValueError(
                        f"[{name}] grace period must be shorter than the rotation interval"
                    )
            self._rotators[name] = rotator

    # --------------------------------------------------------- provider helpers
    def _get_json(self, key: str) -> dict:
        raw = self.provider.get_secret(key)
        try:
            data = json.loads(raw)
        except (TypeError, ValueError) as e:
            raise ValueError(f"Secret {key!r} is not valid JSON") from e
        if not isinstance(data, dict):
            raise TypeError(f"Secret {key!r} must be a JSON object")
        return data

    def _get_optional(self, key: str) -> dict | None:
        """Return the payload, or None if absent/empty. Other errors (network, auth) propagate."""
        try:
            return self._get_json(key) or None
        except (KeyError, ValueError):
            return None

    def _set_json(self, key: str, payload: dict) -> None:
        # Always pass a JSON string so every provider stores the same thing.
        self.provider.set_secret(key, json.dumps(payload))

    def _save_state(self) -> None:
        self.state_store.save(self.state)

    @staticmethod
    def _mask(payload: dict) -> None:
        for value in payload.values():
            if isinstance(value, str):
                mask_in_logs(value)

    @staticmethod
    def _works(rotator: SecretRotator, payload: dict) -> bool:
        try:
            return bool(rotator.verify(payload))
        except Exception as e:  # log the type only; messages may carry secrets
            logger.warning("Verification raised %s", type(e).__name__)
            return False

    @staticmethod
    def _safe_discard(rotator: SecretRotator, current: dict, new: dict) -> None:
        try:
            rotator.discard(current, new)
        except Exception:
            logger.exception("Could not discard an unused credential; remove it manually")

    # ----------------------------------------------------------------- locking
    @contextmanager
    def _run_lock(self) -> Iterator[None]:
        if not self.lock_path:
            yield
            return
        import fcntl  # POSIX only

        with Path(self.lock_path).open("w") as fh:
            try:
                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError("Another rotation run holds the lock") from None
            try:
                yield
            finally:
                fcntl.flock(fh, fcntl.LOCK_UN)

    # --------------------------------------------------------------- main flow
    def run_all(self) -> None:
        failures: list[tuple[str, str]] = []
        with self._run_lock():
            self.state = self.state_store.load()  # load under the lock, so it is fresh
            for cfg in self.secrets:
                name = cfg["name"]
                try:
                    self.process_secret(cfg)
                except Exception as e:
                    # Keep going so one broken target doesn't block the others.
                    logger.exception("[%s] Rotation cycle failed", name)
                    failures.append((name, type(e).__name__))
                    if self.on_failure:
                        try:
                            self.on_failure(name, e)
                        except Exception:
                            logger.exception("[%s] on_failure hook failed", name)
        if failures:
            raise RuntimeError(f"Rotation finished with {len(failures)} failure(s): {failures}")

    def process_secret(self, cfg: dict) -> None:
        name = cfg["name"]
        rotator = self._rotators[name]

        self._recover(name, rotator)  # settle any leftover "<name>__next" first

        now = self._clock()
        record = self.state.setdefault(name, {})

        pending = record.get("pending_revocation")
        if pending:
            grace = cfg.get("grace_period_hours", 24) * 3600
            elapsed = now - pending["rotated_at"]
            if elapsed < grace:
                logger.info(
                    "[%s] Waiting %.1fh before revoking old credential",
                    name,
                    (grace - elapsed) / 3600,
                )
                return  # never start a new rotation during a grace period
            self._revoke(name, rotator, record, pending)

        rotation_seconds = cfg.get("rotation_days", 30) * DAY
        age = now - record.get("last_rotated_at", 0)
        if age < rotation_seconds:
            logger.info(
                "[%s] Healthy. Next rotation in %.1f days", name, (rotation_seconds - age) / DAY
            )
            return

        self._rotate(name, rotator, record, now)

    def _revoke(self, name: str, rotator: SecretRotator, record: dict, pending: dict) -> None:
        active = self._get_json(name)
        # Only revoke the old credential if the store really holds the new one,
        # otherwise we could cut off the credential everyone is still using.
        if rotator.revocation_meta(active) != pending["new_meta"]:
            raise RuntimeError(
                f"[{name}] Stored secret is not the rotated credential; refusing to revoke the old one"
            )
        logger.info("[%s] Grace period elapsed. Revoking old credential", name)
        rotator.revoke_old(active, pending["old_meta"])
        record.pop("pending_revocation", None)
        self._save_state()
        logger.info("[%s] Old credential revoked", name)

    def _rotate(self, name: str, rotator: SecretRotator, record: dict, now: float) -> None:
        logger.info("[%s] Rotation due", name)
        current = self._get_json(name)
        new = rotator.generate(current)
        self._mask(new)

        try:
            self._set_json(
                next_key(name), new
            )  # write-ahead: the new credential is now recoverable
        except Exception:
            self._safe_discard(rotator, current, new)
            raise

        try:
            rotator.activate(current, new)
            if not rotator.verify(new):
                raise RuntimeError(f"[{name}] Verification failed for the new credential")
            if rotator.supports_grace:
                # Record revocation info BEFORE promoting so a crash cannot lose it.
                record["pending_revocation"] = {
                    "rotated_at": now,
                    "old_meta": rotator.revocation_meta(current),
                    "new_meta": rotator.revocation_meta(new),
                }
                self._save_state()
            self._set_json(name, new)  # promote: consumers see the new value from here
        except Exception:
            try:
                self._recover(name, rotator)
            except Exception:
                logger.exception("[%s] Recovery after failed rotation also failed", name)
            raise

        self._set_json(next_key(name), {})
        record["last_rotated_at"] = now
        self._save_state()
        logger.info("[%s] Rotated and verified", name)

    # ---------------------------------------------------------------- recovery
    def _finish(self, name: str, record: dict, now: float) -> None:
        self._set_json(next_key(name), {})
        record["last_rotated_at"] = record.get("pending_revocation", {}).get("rotated_at", now)
        self._save_state()

    def _recover(self, name: str, rotator: SecretRotator) -> None:
        """Settle a leftover "<name>__next" from a crashed or failed rotation."""
        nxt = self._get_optional(next_key(name))
        if not nxt:
            return

        self._mask(nxt)
        record = self.state.setdefault(name, {})
        active = self._get_json(name)
        now = self._clock()

        if active == nxt:
            logger.warning("[%s] Rotation had already been promoted; finishing bookkeeping", name)
            self._finish(name, record, now)
            return

        if self._works(rotator, nxt):
            logger.warning(
                "[%s] Pending credential is live; completing the interrupted rotation", name
            )
            if rotator.supports_grace and "pending_revocation" not in record:
                record["pending_revocation"] = {
                    "rotated_at": now,
                    "old_meta": rotator.revocation_meta(active),
                    "new_meta": rotator.revocation_meta(nxt),
                }
                self._save_state()
            self._set_json(name, nxt)
            self._finish(name, record, now)
            return

        if self._works(rotator, active):
            # The new credential never became usable and the old one still is.
            # (For single-credential targets, a working old credential proves
            # the change was never applied, so discarding is safe.)
            logger.warning("[%s] Abandoning an unusable pending credential", name)
            self._safe_discard(rotator, active, nxt)
            if record.pop("pending_revocation", None) is not None:
                self._save_state()
            self._set_json(next_key(name), {})
            return

        raise RuntimeError(
            f"[{name}] Neither the stored nor the pending credential verifies. "
            f"The pending one is kept in '{next_key(name)}'; manual intervention required"
        )
