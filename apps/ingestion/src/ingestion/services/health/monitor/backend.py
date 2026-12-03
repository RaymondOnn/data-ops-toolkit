# backend.py
"""Health store backends: in-memory (with snapshot persistence) and Ray proxy."""

import json
import time
from collections.abc import Callable
from pathlib import Path

from loguru import logger
from resilience.circuit_breaker.base import BreakerState

try:
    import ray
except ImportError:  # pragma: no cover
    ray = None

LOG = logger

Clock = Callable[[], float]


class MemoryHealthStore:
    """In-memory service registry with persistence to health snapshot files."""

    def __init__(
        self,
        health_dir: Path | None = None,
        *,
        clock: Clock | None = None,
    ) -> None:
        self._health_dir = Path(health_dir) if health_dir else None
        self._clock: Clock = clock or time.time
        self._states: dict[str, BreakerState] = {}
        self._failures: dict[str, int] = {}
        self._last_failures: dict[str, float] = {}
        self._last_reported: dict[str, float] = {}
        if self._health_dir:
            self._health_dir.mkdir(parents=True, exist_ok=True)
            self.hydrate_from_snapshots()

    def hydrate_from_snapshots(self) -> None:
        """Hydrate in-memory state from existing health JSON files."""
        if not self._health_dir or not self._health_dir.exists():
            return
        for path in self._health_dir.glob("*.json"):
            if path.name.endswith(".tmp"):
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                svc = data["service"].lower()
                state = BreakerState(data["state"])
                self._states[svc] = state
                self._failures[svc] = int(data.get("failures", 0))
                if (opened := data.get("opened_at")) is not None:
                    self._last_failures[svc] = float(opened)
            except Exception as exc:
                LOG.warning(
                    "Failed to hydrate health snapshot.",
                    path=str(path),
                    error=str(exc),
                )

    def get_state(self, name: str) -> BreakerState:
        return self._states.get(name.lower(), BreakerState.CLOSED)

    def set_state(self, name: str, state: BreakerState) -> None:
        svc = name.lower()
        prev = self._states.get(svc)
        self._states[svc] = state
        if state == BreakerState.OPEN:
            if prev != BreakerState.OPEN:
                self._last_failures[svc] = self._clock()
            self._create_artifact(svc, state)
        else:
            self._last_failures.pop(svc, None)
            self._remove_artifact(svc)

    def _create_artifact(self, svc: str, state: BreakerState) -> None:
        if not self._health_dir:
            return
        payload = {
            "service": svc,
            "state": state.value,
            "opened_at": self._last_failures.get(svc),
            "failures": self._failures.get(svc, 0),
        }
        path = self._health_dir / f"{svc}.json"
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp.rename(path)

    def _remove_artifact(self, svc: str) -> None:
        if self._health_dir:
            (self._health_dir / f"{svc}.json").unlink(missing_ok=True)

    def get_failures(self, name: str) -> int:
        return self._failures.get(name.lower(), 0)

    def get_last_failure(self, name: str) -> float | None:
        return self._last_failures.get(name.lower())

    def record_failure(self, name: str, debounce_seconds: float = 5.0) -> int:
        svc = name.lower()
        now = self._clock()
        if now - self._last_reported.get(svc, 0.0) < debounce_seconds:
            return self._failures.get(svc, 0)
        count = self._failures.get(svc, 0) + 1
        self._failures[svc] = count
        self._last_reported[svc] = now
        LOG.warning(
            "Service failure recorded.",
            service=svc,
            failures=count,
            state=self.get_state(svc),
        )
        return count

    def reset(self, name: str) -> None:
        svc = name.lower()
        self._failures.pop(svc, None)
        self._last_failures.pop(svc, None)
        self._last_reported.pop(svc, None)
        self.set_state(svc, BreakerState.CLOSED)


class RayHealthStore:
    """Proxy that forwards every operation to a Ray actor running MemoryHealthStore."""

    def __init__(self, actor: object) -> None:
        if ray is None:
            raise RuntimeError("RayHealthStore requires ray to be installed")
        self._ray = ray
        self._actor = actor

    def get_state(self, name: str) -> BreakerState:
        return self._ray.get(self._actor.get_state.remote(name))  # type: ignore[attr-defined]

    def get_failures(self, name: str) -> int:
        return self._ray.get(self._actor.get_failures.remote(name))  # type: ignore[attr-defined]

    def get_last_failure(self, name: str) -> float | None:
        return self._ray.get(self._actor.get_last_failure.remote(name))  # type: ignore[attr-defined]

    def set_state(self, name: str, state: BreakerState) -> None:
        self._ray.get(self._actor.set_state.remote(name, state))  # type: ignore[attr-defined]

    def record_failure(self, name: str, debounce_seconds: float = 5.0) -> int:
        return self._ray.get(
            self._actor.record_failure.remote(name, debounce_seconds)  # type: ignore[attr-defined]
        )

    def reset(self, name: str) -> None:
        self._ray.get(self._actor.reset.remote(name))  # type: ignore[attr-defined]
