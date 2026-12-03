"""Immutable request descriptor. Pure data; nothing here sends HTTP."""

from http import HTTPMethod
from typing import TYPE_CHECKING, Any

import msgspec
from msgspec import Struct, field

if TYPE_CHECKING:
    from .auth import BaseAuth


_NO_DEFAULT: Any = object()


class Request(Struct, frozen=True):
    """Immutable HTTP request descriptor.

    Frozen so cursors can pass it around without defensive copies; every
    mutation returns a new instance via `msgspec.structs.replace`.
    """

    method: HTTPMethod
    path_or_url: str
    params: dict[str, Any] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)
    json_body: dict[str, Any] | None = None
    runtime_vars: dict[str, Any] = field(default_factory=dict)
    auth: "BaseAuth | None" = None
    stream: bool = False

    def with_params(self, extra: dict[str, Any]) -> "Request":
        """Return a copy with `extra` merged into params (right-biased)."""
        return msgspec.structs.replace(self, params={**self.params, **extra})

    def with_url(self, url: str) -> "Request":
        """Return a copy pointing at a fully-qualified URL, params cleared.

        Used by OData cursors whose `nextLink` already carries query params.
        """
        return msgspec.structs.replace(self, path_or_url=url, params={}, runtime_vars={})
