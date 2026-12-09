"""Where health lives. MemoryBreakerStore applies the rules in state.py under a lock,
so every transition is atomic. In a Ray cluster one MemoryBreakerStore runs inside a
named actor (one clock, one writer) and workers talk to it through RayBreakerStore."""

import json
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Protocol

from loguru import logger

from . import state
from .base import BreakerState
from .state import Admission, BreakerPolicy, BreakerRecord

SNAPSHOT_FILE = "breaker_snapshot.json"
Clock = Callable[[], float]


def make_key(name: str) -> str:
    return name.lower()


class BreakerStore(Protocol):
    def get(self, name: str) -> BreakerRecord: ...
    def admit(self, name: str, policy: BreakerPolicy) -> Admission: ...
    def record_success(self, name: str) -> BreakerRecord: ...
    def record_failure(self, name: str, policy: BreakerPolicy) -> BreakerRecord: ...
    def reset(self, name: str) -> BreakerRecord: ...


class MemoryBreakerStore:
    """Health in memory; non-CLOSED services are mirrored to <snapshot_dir>/breaker_snapshot.json
    (best effort: disk problems are logged, memory stays the source of truth).

    The file is a restart-recovery snapshot, written atomically and read once at startup.
    Only one store may own a given snapshot_dir: a second writer would overwrite the first.
    """

    def __init__(self, snapshot_dir: Path | None = None, *, clock: Clock = time.time) -> None:
        self._dir = Path(snapshot_dir) if snapshot_dir else None
        self._file = self._dir / SNAPSHOT_FILE if self._dir else None
        self._clock = clock  # wall clock: opened_at is persisted across restarts
        self._lock = threading.Lock()
        self._records: dict[str, BreakerRecord] = {}
        if self._dir and self._file:
            self._dir.mkdir(parents=True, exist_ok=True)
            self._bootstrap()

    def get(self, name: str) -> BreakerRecord:
        with self._lock:
            return self._records.get(make_key(name), BreakerRecord())

    def admit(self, name: str, policy: BreakerPolicy) -> Admission:
        key = make_key(name)
        with self._lock:
            old = self._records.get(key, BreakerRecord())
            admission = state.admit(old, self._clock(), policy)
            self._commit(key, old, admission.health)
            return admission

    def record_success(self, name: str) -> BreakerRecord:
        key = make_key(name)
        with self._lock:
            old = self._records.get(key, BreakerRecord())
            return self._commit(key, old, state.record_success(old))

    def record_failure(self, name: str, policy: BreakerPolicy) -> BreakerRecord:
        key = make_key(name)
        with self._lock:
            old = self._records.get(key, BreakerRecord())
            return self._commit(key, old, state.record_failure(old, self._clock(), policy))

    def reset(self, name: str) -> BreakerRecord:
        """Operator override: force CLOSED."""
        key = make_key(name)
        with self._lock:
            return self._commit(key, self._records.get(key, BreakerRecord()), BreakerRecord())

    def _commit(self, svc: str, old: BreakerRecord, new: BreakerRecord) -> BreakerRecord:
        if new == old:
            return new
        if new == BreakerRecord():
            self._records.pop(svc, None)
        else:
            self._records[svc] = new
        if new.state is not old.state:
            logger.warning("Circuit state changed.", service=svc, old=old.state, new=new.state)
        if new.state is not old.state or new.state is not BreakerState.CLOSED:
            self._persist()
        return new

    def _persist(self) -> None:
        """Rewrite the snapshot with every service that is not CLOSED."""
        if not self._file:
            return
        services = {
            svc: {
                "state": h.state.value,
                "failures": h.failures,
                "opened_at": h.opened_at,
            }
            for svc, h in self._records.items()
            if h.state is not BreakerState.CLOSED
        }
        try:
            tmp = self._file.with_suffix(".json.tmp")
            tmp.write_text(json.dumps({"services": services}, indent=2), encoding="utf-8")
            tmp.replace(self._file)  # atomic: a crash never leaves a half-written file
        except OSError as exc:
            logger.warning(
                "Failed to persist health snapshot.",
                path=str(self._file),
                error=str(exc),
            )

    def _bootstrap(self) -> None:
        assert self._file is not None
        try:
            data = json.loads(self._file.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return
        except (OSError, ValueError) as exc:
            logger.warning(
                "Ignoring unreadable health snapshot.",
                path=str(self._file),
                error=str(exc),
            )
            return
        services = data.get("services", {}) if isinstance(data, dict) else {}
        for svc, entry in services.items():
            try:
                opened_at = entry.get("opened_at")
                self._records[make_key(svc)] = BreakerRecord(
                    state=BreakerState(entry["state"]),
                    failures=int(entry.get("failures", 0)),
                    opened_at=None if opened_at is None else float(opened_at),
                )
            except (ValueError, KeyError, TypeError, AttributeError) as exc:
                logger.warning("Skipping bad health entry.", service=svc, error=str(exc))
