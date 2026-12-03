from collections.abc import Generator
from typing import TYPE_CHECKING, Any

from metaclasses.registry import ClassRegistry
from resilience.circuit_breaker.base import BreakerState

from ingestion.services.health.monitor.breakers import breaker_for
from ingestion.services.health.monitor.monitor import get_service_monitor

if TYPE_CHECKING:
    import polars as pl

    from ingestion.services.contracts import Archive, Sink, Source

    # During type checking, Service pretends to inherit all protocols
    class _ServiceProtocolBase(Source, Sink, Archive):
        pass

else:

    class _ServiceProtocolBase:
        pass


class Service(
    ClassRegistry,
    _ServiceProtocolBase,
    registry_name="ServiceRegistry",
    auto_key=True,
    instance_cache=True,
    module_paths=[
        "ingestion.services.file",
        "ingestion.services.database",
        "ingestion.services.api",
    ],
):
    """
    Base class for all resilient services.
    Ensures the decorator can find the 'name' for the Registry.
    """

    name: str
    config: dict[str, Any]

    def __init__(self, name: str | None = None, **config: Any):
        """
        Initializes the service with a unique name and configuration.

        Args:
            name: Human-readable name or identifier for the service instance.
            **config: Driver-specific configuration parameters.
        """
        self.name = name or config.get("type") or self.__class__.__name__.lower()
        self.config = config

    @property
    def connector(self) -> Any:
        raise NotImplementedError

    @property
    def breaker(self):
        return breaker_for(self.name)

    def _call(self, fn, *args, **kwargs):
        """Invoke a DB/FS call, recording exactly one failure per raised exception.

        Usage:
            return self._call(self.connector.command, sql)

        This is the single place failures are recorded. Do not wrap calls in
        @monitor(); that decorator is retired for service methods.
        """
        breaker = self.breaker
        mon = get_service_monitor()

        breaker.sync_state(mon.get_state(name=self.name))
        breaker.allow(mon.get_last_failure(name=self.name))

        try:
            result = fn(*args, **kwargs)
        except breaker.tracked_exceptions:
            breaker.fail(mon.record_failure(name=self.name))
            mon.set_state(name=self.name, state=breaker.state)
            raise

        if breaker.state != BreakerState.CLOSED:
            breaker.reset()
            mon.reset(name=self.name)
        return result

    def probe(self, target: str | None = None) -> bool:
        """
        Health probe interface for the service.

        Returns:
            bool: True if responsive and healthy, False otherwise.
        """
        return True

    # @abstractmethod

    def fetch_df(self, query: str) -> Generator["pl.DataFrame", Any, None]:
        """
        Base signature for streaming DataFrames.

        Args:
            query: The SQL query or command to execute.

        Yields:
            pl.DataFrame: A batch of results.

        Raises:
            NotImplementedError: If the service does not support streaming.
        """
        raise NotImplementedError("Service does not support fetch_df()")

    def setup_resource(self, target: str, **kwargs: Any):
        raise NotImplementedError
