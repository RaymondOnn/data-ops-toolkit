# api/paginate/payload.py
"""Response → payload decoding.

A "payload" is whatever a Response carries that the caller cares about:
    dict | list  — parsed JSON body
    bytes        — raw binary (Parquet, image, NDJSON, XML, zip, ...)
    str          — filesystem path (when the reader streamed to disk)

Transport-adjacent: only knows about niquests.Response. Does NOT know about
Polars, DataFrames, JMESPath, or endpoint configs.
"""

import logging
from abc import ABC, abstractmethod
from collections.abc import Iterator
from enum import StrEnum
from pathlib import Path
from typing import Any

import msgspec
import niquests
from metaclasses.registry import ClassRegistry

LOG = logging.getLogger(__name__)

Payload = Any
_NO_PAYLOAD = object()  # sentinel for "no payload yielded"


def payload_size(payload: Payload) -> int:
    """Best-effort count. Exact for list; len of top-level keys for dict;
    byte length for bytes/str; 0 otherwise."""
    if isinstance(payload, (list | bytes | str)):
        return len(payload)
    if isinstance(payload, dict):
        return len(payload)
    return 0


class PayloadReaderType(StrEnum):
    """Built-in payload reader kinds. String values are the registry keys."""

    JSON = "json"
    BYTES = "bytes"
    SMART = "smart"
    STREAM = "stream"
    CUSTOM_PYTHON = "custom_python"


class PayloadReaderConfig(msgspec.Struct, kw_only=True):
    type: PayloadReaderType = PayloadReaderType.SMART
    class_path: str | None = None
    kwargs: dict[str, Any] = msgspec.field(default_factory=dict)


class PayloadReader(
    ABC,
    ClassRegistry,
    registry_name="PayloadReaderRegistry",
    auto_key=True,
    instance_cache=False,
):
    """Reads 0 or 1 payloads from a live Response.

    Contract:
      - Yield 1 payload → pipeline continues.
      - Yield 0 payloads → caller treats the page as empty.
      - Must consume the response body before returning.
      - Must be safe to call exactly once per Response.
    """

    @abstractmethod
    def read(self, resp: niquests.Response) -> Iterator[Payload]:
        """Extract the payload from `resp`. Yields exactly 0 or 1 items."""


@PayloadReader.register(PayloadReaderType.JSON)
class JSONPayloadReader(PayloadReader):
    """Parse the response as JSON. Raises on invalid JSON."""

    def read(self, resp: niquests.Response) -> Iterator[Payload]:
        yield resp.json()


@PayloadReader.register(PayloadReaderType.BYTES)
class BytesPayloadReader(PayloadReader):
    """Return the raw body, ignoring Content-Type."""

    def read(self, resp: niquests.Response) -> Iterator[Payload]:
        yield resp.content


@PayloadReader.register(PayloadReaderType.SMART)
class SmartPayloadReader(PayloadReader):
    """JSON if the response is JSON, else raw bytes. Pipeline default."""

    def read(self, resp: niquests.Response) -> Iterator[Payload]:
        yield resp.json() if resp.is_json else resp.content


@PayloadReader.register(PayloadReaderType.STREAM)
class StreamPayloadReader(PayloadReader):
    """Drain the response to disk, yield the path."""

    def __init__(self, output_path: str | Path, chunk_size: int = 8192):
        self.output_path = Path(output_path)
        self.chunk_size = chunk_size

    def read(self, resp: niquests.Response) -> Iterator[Payload]:
        with self.output_path.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=self.chunk_size):
                if chunk:
                    f.write(chunk)
        yield str(self.output_path)


# Module-level singleton — readers are stateless except StreamPayloadReader.
DEFAULT_PAYLOAD_READER = SmartPayloadReader()
