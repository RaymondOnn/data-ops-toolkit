import logging
from collections.abc import Iterator
from http import HTTPMethod
from typing import Any

import msgspec
import niquests
import polars as pl
from utils.packages import import_callable, import_class

from .client import ClientConfig, RESTClient, RetryConfig
from .config import EndpointSpec
from .hooks import Hooks, NoOpHooks
from .paginate.cursor import PageCursor, PageCursorType
from .paginate.stream import iter_pages, iter_pages_prefetch
from .parse import JSONParser, Parser, ParserType
from .payload import (
    DEFAULT_PAYLOAD_READER,
    PayloadReader,
    PayloadReaderType,
)

LOG = logging.getLogger(__name__)


class APIConnector:
    """Single access point for API functionality.

    Owns: transport (delegated to RESTClient), spec resolution, pagination,
    payload extraction, DataFrame parsing, and record streaming.

    App-specific orchestration (config loading, domain methods) lives in
    APIService, which is a thin wrapper over this class.
    """

    def __init__(
        self,
        base_url: str,
        endpoints: dict[str, EndpointSpec | dict[str, Any]] | None = None,
        auth: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        retry_config: dict[str, Any] | RetryConfig | None = None,
        client_config: dict[str, Any] | ClientConfig | None = None,
        session: niquests.Session | None = None,
        hooks: Hooks | None = None,
        retrier: Any = None,  # For testing only
    ):
        self.hooks = hooks or NoOpHooks()
        self.endpoints: dict[str, EndpointSpec] = {
            name: spec if isinstance(spec, EndpointSpec) else msgspec.convert(spec, EndpointSpec)
            for name, spec in (endpoints or {}).items()
        }
        self.client = RESTClient(
            base_url=base_url,
            auth=auth,
            headers=headers,
            retry_config=retry_config,
            client_config=client_config,
            session=session,
            hooks=self.hooks,
        )

    # ==================================================================
    # 1. Escape hatches — raw transport
    # ==================================================================

    def get(self, endpoint_or_url: str, **kwargs) -> niquests.Response:
        """Direct GET. Use for one-off calls that don't fit the pipeline."""
        return self.client.get(endpoint_or_url, **kwargs)

    def post(self, endpoint_or_url: str, **kwargs) -> niquests.Response:
        return self.client.post(endpoint_or_url, **kwargs)

    def put(self, endpoint_or_url: str, **kwargs) -> niquests.Response:
        return self.client.put(endpoint_or_url, **kwargs)

    def delete(self, endpoint_or_url: str, **kwargs) -> niquests.Response:
        return self.client.delete(endpoint_or_url, **kwargs)

    def download(self, endpoint_or_url: str, destination_path: str, **kwargs) -> str:
        return self.client.download_file(endpoint_or_url, destination_path, **kwargs)

    def ping(self, endpoint_path: str = "", **kwargs) -> bool:
        return self.client.ping(endpoint_path, **kwargs)

    # ==================================================================
    # 2. Spec + strategy resolution (internal)
    # ==================================================================

    def _spec(self, endpoint_name: str) -> EndpointSpec:
        if endpoint_name in self.endpoints:
            return self.endpoints[endpoint_name]
        # Ad-hoc URL convenience — treat bare names as literal paths.
        return EndpointSpec(path=endpoint_name)

    def _build_cursor(self, spec: EndpointSpec) -> PageCursor | None:
        cfg = spec.paginator
        if cfg is None or cfg.type == PageCursorType.AUTO:
            return None
        if cfg.type == PageCursorType.CUSTOM_PYTHON:
            if not cfg.class_path:
                raise ValueError("Custom paginator requires 'class_path'.")
            return import_class(cfg.class_path, base=PageCursor)(**cfg.kwargs)
        return PageCursor.create(cfg.type.value, **cfg.kwargs)

    def _build_payload_reader(self, spec: EndpointSpec) -> PayloadReader:
        cfg = spec.payload_reader  # (or spec.response_handler — see below)
        if cfg is None or cfg.type == PayloadReaderType.SMART:
            return DEFAULT_PAYLOAD_READER

        if cfg.type == PayloadReaderType.CUSTOM_PYTHON:
            if not cfg.class_path:
                raise ValueError("Custom payload reader requires 'class_path'.")
            return import_callable(cfg.class_path)(**cfg.kwargs)

        # STREAM needs kwargs (output_path); JSON/BYTES don't.
        return PayloadReader.create(cfg.type, **cfg.kwargs)

    def _build_parser(self, spec: EndpointSpec) -> Parser:
        cfg = spec.parser
        if cfg is None:
            return JSONParser()
        if cfg.type == ParserType.CUSTOM_PYTHON:
            if not cfg.class_path:
                raise ValueError("Custom parser requires 'class_path'.")
            return import_callable(cfg.class_path)(**cfg.kwargs)
        return Parser.create(cfg.type, **cfg.kwargs)

    # ==================================================================
    # 3. Pipeline — pagination → payloads → DataFrames → records
    # ==================================================================

    def paginate(
        self,
        endpoint_name: str,
        *,
        payload_reader: PayloadReader | None = None,
        prefetch: bool = False,
        prefetch_buffer: int = 1,
        method: HTTPMethod | None = None,
        runtime_vars: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> Iterator[Any]:
        """Yield one payload per page.

        Payload shape depends on the endpoint's extractor (or the override):
          - JSON endpoint         → dict | list
          - FILE endpoint         → bytes
          - STREAM endpoint       → str (materialised path)
        """
        spec = self._spec(endpoint_name)
        first = spec.to_request(
            method=method,
            runtime_vars=runtime_vars,
            headers=headers,
            json_body=json_body,
        )
        # selected_payload_reader = payload_reader or self._build_payload_reader(spec)
        # selected_cursor = self._build_cursor(spec)
        kwargs = {
            "cursor": self._build_cursor(spec),
            "payload_reader": payload_reader or self._build_payload_reader(spec),
            "endpoint": endpoint_name,
            "hooks": self.hooks,
        }
        if prefetch:
            return iter_pages_prefetch(
                self.client,
                first,
                buffer=prefetch_buffer,
                **kwargs,
            )
        return iter_pages(
            self.client,
            first,
            **kwargs,
        )

    # Alias kept for backward compatibility; new code should call .paginate()
    def fetch_all_pages(self, endpoint_name: str, **kwargs) -> Iterator[Any]:
        return self.paginate(endpoint_name, **kwargs)

    def fetch_df(self, endpoint_name: str, **kwargs) -> Iterator[pl.DataFrame]:
        """Yield one DataFrame per page."""
        spec = self._spec(endpoint_name)
        parser = self._build_parser(spec)
        for payload in self.paginate(endpoint_name, **kwargs):
            df = parser(payload)
            if not df.is_empty():
                yield df

    def to_frame(self, endpoint_name: str, **kwargs) -> pl.DataFrame:
        """Concatenate all pages into a single DataFrame."""
        frames = list(self.fetch_df(endpoint_name, **kwargs))
        return pl.concat(frames, how="diagonal_relaxed") if frames else pl.DataFrame()

    def extract(self, endpoint_name: str, **kwargs) -> Iterator[dict[str, Any]]:
        """Yield individual record dicts across all pages."""
        for df in self.fetch_df(endpoint_name, **kwargs):
            yield from df.iter_rows(named=True)

    def parse_payloads(self, raw_payload: Any, endpoint_name: str) -> pl.DataFrame:
        """Parse a single payload as if it came from `endpoint_name`.

        Used by distributed workers (e.g. Ray consumers) that receive raw
        payloads out-of-band and need to parse them without an HTTP round-trip.
        """
        return self._build_parser(self._spec(endpoint_name))(raw_payload)
