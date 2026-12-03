from http import HTTPMethod
from typing import Any

import msgspec

from .paginate.cursor import PageCursorConfig
from .types import Request


class PluginConfig(msgspec.Struct, kw_only=True):
    """Common shape for pluggable strategy configs (auth, cursor, handler)."""

    type: str = "auto"
    class_path: str | None = None
    kwargs: dict[str, Any] = msgspec.field(default_factory=dict)


class EndpointSpec(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Typed replacement for the `dict[str, Any]` endpoint spec."""

    path: str
    method: HTTPMethod = HTTPMethod.GET
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    params: dict[str, Any] = msgspec.field(default_factory=dict)
    paginator: PageCursorConfig | None = None
    payload_reader: PluginConfig | None = None
    parser: PluginConfig | None = None

    def to_request(
        self,
        *,
        method: HTTPMethod | None = None,
        runtime_vars: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> Request:
        return Request(
            method=method or self.method,
            path_or_url=self.path,
            params={**self.params, **(params or {})},
            headers={**self.headers, **(headers or {})},
            json_body=json_body,
            runtime_vars=runtime_vars or {},
        )
