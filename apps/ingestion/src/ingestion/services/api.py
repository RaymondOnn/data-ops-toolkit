from collections.abc import Generator, Sequence
from typing import Any

import polars as pl
from api.connector import APIConnector
from credentials.secret import Secret
from loguru import logger

from ingestion.services.base import Service
from ingestion.services.contracts import Source

LOG = logger

_EMPTY_DF = pl.DataFrame()  # shared empty; avoids per-page allocation
_SENTINEL = object()


def _resolve_secrets(value: Any) -> Any:
    """Recursively replace Secret placeholders with resolved values."""
    if isinstance(value, Secret):
        return value.resolve(url_encode=False)
    if isinstance(value, dict):
        return {k: _resolve_secrets(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve_secrets(v) for v in value]
    return value


@Service.register()
class APIService(Service):
    def __init__(
        self,
        base_url: str,
        endpoints: dict[str, Any] | None = None,
        auth: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        retry_config: dict[str, Any] | None = None,
        client_config: dict[str, Any] | None = None,
        name: str | None = None,
        **config: Any,
    ):
        super().__init__(name, **config)
        self.base_url = base_url
        self.endpoints = endpoints or {}
        self.auth = auth
        self.headers = headers
        self.retry_config = retry_config
        self.client_config = client_config
        self._connector: APIConnector | None = None

    # ---------------------------------------------------------------- connector

    @property
    def connector(self) -> APIConnector:
        """Lazy-cached connector. Rebuilt only after `reset_client()`."""
        if self._connector is None:
            self._connector = self._build_connector()
        return self._connector

    def _build_connector(self) -> APIConnector:
        return APIConnector(
            base_url=self.base_url,
            endpoints=self.endpoints,
            auth=_resolve_secrets(self.auth),
            headers=_resolve_secrets(self.headers),
            retry_config=self.retry_config,
            client_config=self.client_config,
        )

    def reset_client(self) -> None:
        """Drop the cached connector; next access rebuilds it."""
        LOG.warning("Resetting API connector for %s", self.__class__.__qualname__)
        self._connector = None

    # ---------------------------------------------------------------- probe

    def probe(self, target: str | None = None) -> bool:
        """Can we get a valid response from this endpoint?"""
        if not target:
            LOG.warning(f"API probe for {self.name} needs an endpoint name")
            return False
        try:
            return self.connector.ping()
        except Exception as err:
            LOG.warning(f"API probe failed for {self.name}: {err}")
            return False


@Service.register()
class APISource(APIService, Source):
    """API data source complying with Source Protocol."""

    def resolve_identity(self, target: str, items: list[str] | None = None, **kwargs: Any) -> str:
        runtime_vars = kwargs.get("runtime_vars") or {}
        partition_date = runtime_vars.get("partition_date")
        base_id = f"{self.name}::{target.lstrip('/')}"
        return f"{base_id} (partition={partition_date})" if partition_date else base_id

    def parallelize(
        self,
        target: str,
        sql_context: Any = None,
        num_workers: int | None = None,
        filter_condition: str | None = None,
        **kwargs: Any,
    ) -> Sequence[dict[str, Any]]:
        """API endpoints are single-fetch (serial pagination). One unit per target."""
        runtime_vars = kwargs.get("runtime_vars") or {}
        if kwargs.get("partition_date") and "partition_date" not in runtime_vars:
            runtime_vars["partition_date"] = kwargs["partition_date"]
        return [{"endpoint_name": target, "runtime_vars": runtime_vars}]

    def get_payloads(self, unit: dict[str, Any] | str) -> Generator[Any, None, None]:
        """Yield raw payloads (dict / list / bytes / path) without parsing.

        Producer-side primitive used by the extraction pipeline so that
        payload → DataFrame construction happens on consumer workers, not on
        the single producer thread.

        Each yielded item is the output of the endpoint's configured
        `PayloadReader` (JSON body → dict/list, FILE → bytes, STREAM → path).
        Consumers are responsible for invoking the endpoint's `Parser` on it.

        Unlike `pull()`, this never calls `fetch_df()` — no JMESPath selection,
        no Polars construction. That work is offloaded downstream.
        """
        endpoint_name = unit["endpoint_name"] if isinstance(unit, dict) else unit
        runtime_vars = unit.get("runtime_vars") if isinstance(unit, dict) else None

        gen = self.connector.paginate(endpoint_name, runtime_vars=runtime_vars)
        while True:
            payload = self._call(lambda: next(gen, _SENTINEL))
            if payload is _SENTINEL:
                return
            yield payload

    def pull(
        self, unit: dict[str, Any] | str, **kwargs: Any
    ) -> Generator[tuple[pl.DataFrame, pl.DataFrame], None, None]:
        """Stream parsed DataFrames across API pages.

        Uses `APIConnector.fetch_df()` so payload → DataFrame conversion (JMESPath
        selection, CSV/Parquet parsing) happens through the endpoint's configured
        parser. Heavy column work (flatten, schema, PK) is left to the consumer.
        """
        endpoint_name = unit["endpoint_name"] if isinstance(unit, dict) else unit
        runtime_vars = (
            unit.get("runtime_vars") if isinstance(unit, dict) else kwargs.get("runtime_vars")
        )

        gen = self.connector.fetch_df(endpoint_name, runtime_vars=runtime_vars)
        while True:
            try:
                df = self._call(lambda: next(gen))
            except StopIteration:
                return
            yield df, _EMPTY_DF
