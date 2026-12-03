import threading

from clients.base import ClientCantConnect
from niquests.exceptions import ConnectionError as NiquestsConnectionError
from niquests.exceptions import Timeout as NiquestsTimeout
from resilience.circuit_breaker.distributed import DistributedBreaker

_DEFAULT = {
    "failure_threshold": 3,
    "timeout_secs": 300,
    "tracked_exceptions": (
        ClientCantConnect,
        ConnectionError,
        TimeoutError,
        NiquestsConnectionError,
        NiquestsTimeout,
    ),
}
_PER_SERVICE: dict[str, dict] = {}
_breakers: dict[str, DistributedBreaker] = {}
_lock = threading.Lock()


def breaker_for(name: str) -> DistributedBreaker:
    key = name.lower()
    with _lock:
        breaker = _breakers.get(key)
        if breaker is None:
            cfg = {**_DEFAULT, **_PER_SERVICE.get(key, {})}
            breaker = DistributedBreaker(**cfg)
            _breakers[key] = breaker
        return breaker


def configure(name: str, **overrides: object) -> None:
    """Optional per-service overrides; call before first use."""
    _PER_SERVICE[name.lower()] = overrides


# def get_monitor() -> type[ServiceMonitor]:
#     """Accessor for the singleton ServiceMonitor facade.

#     Exists so decorators can inject a different monitor in tests.
#     """
#     from .monitor import ServiceMonitor
#     return ServiceMonitor

# def monitor(
#     breaker_for: Callable[[str], DistributedBreaker] = breaker_for,
#     monitor_fn: Callable[[], type[ServiceMonitor]] = get_monitor,
# ) -> Callable:
#     """Decorator that protects a service method with a shared circuit breaker.

#     On each call the decorator checks ServiceMonitor with local TTL caching,
#     bypassing remote coordination during normal healthy execution.
#     """

#     def decorator(func: Callable) -> Callable:
#         @functools.wraps(func)
#         def wrapper(self, *args, **kwargs):
#             mon = monitor_fn()
#             svc = self.name
#             breaker = breaker_for(svc)

#             breaker.sync_state(mon.get_state(svc))
#             breaker.allow(mon.get_last_failure(svc))

#             try:
#                 result = func(self, *args, **kwargs)
#             except breaker.tracked_exceptions:
#                 breaker.fail(mon.record_failure(svc))
#                 mon.set_state(svc, breaker.state)
#                 raise

#             if breaker.state != BreakerState.CLOSED:
#                 breaker.reset()
#                 mon.reset(svc)
#             return result

#         return wrapper

#     return decorator
