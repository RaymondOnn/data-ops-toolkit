from abc import ABC, abstractmethod
from enum import StrEnum
from typing import Any

import jmespath
from api.types import Request
from metaclasses.registry import ClassRegistry
from msgspec import Struct, field


class PageCursorType(StrEnum):
    CURSOR = "cursor"
    ODATA = "odata"
    PAGE_NUMBER = "page_number"
    OFFSET = "offset"
    CUSTOM_PYTHON = "custom_python"
    AUTO = "auto"


class PageCursorConfig(Struct, kw_only=True):
    type: PageCursorType = PageCursorType.AUTO
    class_path: str | None = None
    kwargs: dict[str, Any] = field(default_factory=dict)


class PageCursor(
    ABC,
    ClassRegistry,
    registry_name="PaginatorRegistry",
    auto_key=True,
    instance_cache=False,
):
    @abstractmethod
    def update_state(self, response_body: Any) -> bool:
        """Parse response; return True if a next page exists and state is updated."""

    @abstractmethod
    def get_params(self) -> dict[str, Any]:
        """Query/body params for the next page request."""

    def next_page(self, body: Any, base: Request) -> Request | None:
        """Return the request for the next page, or None if pagination is done.

        Default implementation: delegate to update_state() + get_params().
        Override for cursors that manage URLs (e.g. OData).
        """
        if not self.update_state(body):
            return None
        return base.with_params(self.get_params())


@PageCursor.register(PageCursorType.CURSOR)
class TokenCursor(PageCursor):
    def __init__(self, cursor_path: str = "next_cursor", param_name: str = "cursor"):
        self.cursor_path = cursor_path
        self.param_name = param_name
        self.next_cursor: str | None = None

    def update_state(self, response_body: Any) -> bool:
        if not isinstance(response_body, dict):
            return False
        val: Any = response_body
        for k in self.cursor_path.split("."):
            val = val.get(k) if isinstance(val, dict) else None
        self.next_cursor = str(val) if val is not None else None
        return bool(self.next_cursor)

    def get_params(self) -> dict[str, Any]:
        return {self.param_name: self.next_cursor} if self.next_cursor else {}


@PageCursor.register(PageCursorType.ODATA)
class ODataNextLinkCursor(PageCursor):
    def __init__(self, next_link_path: str = '"@odata.nextLink"'):
        self.next_link_path = next_link_path
        self.next_url: str | None = None

    def update_state(self, response_body: Any) -> bool:
        if not isinstance(response_body, dict):
            return False
        self.next_url = jmespath.search(self.next_link_path, response_body)
        return bool(self.next_url)

    def get_params(self) -> dict[str, Any]:
        return {}  # next URL already carries all params

    def next_page(self, body: Any, base: Request) -> Request | None:
        if not self.update_state(body):
            return None
        url = self.next_url
        if not url:
            raise RuntimeError(
                "ODataNextLinkCursor.update_state returned True but next_url is empty"
            )
        return base.with_url(url)


@PageCursor.register(PageCursorType.PAGE_NUMBER)
class PageNumberCursor(PageCursor):
    def __init__(
        self,
        page_param: str = "page",
        initial_page: int = 1,
        total_pages_path: str | None = "total_pages",
        data_path: str | None = "data",
    ):
        self.page_param = page_param
        self.current_page = initial_page
        self.total_pages_path = total_pages_path
        self.data_path = data_path
        self.has_next = True

    def _get_nested(self, data: Any, path: str) -> Any:
        val: Any = data
        for k in path.split("."):
            val = val.get(k) if isinstance(val, dict) else None
        return val

    def update_state(self, response_body: Any) -> bool:
        if not isinstance(response_body, dict):
            self.has_next = False
            return False

        if self.total_pages_path:
            total_pages = self._get_nested(response_body, self.total_pages_path)
            if total_pages is not None:
                self.has_next = self.current_page < int(total_pages)
                if self.has_next:
                    self.current_page += 1
                return self.has_next

        if self.data_path:
            data = self._get_nested(response_body, self.data_path)
            if isinstance(data, list) and data:
                self.current_page += 1
                self.has_next = True
                return True

        self.has_next = False
        return False

    def get_params(self) -> dict[str, Any]:
        return {self.page_param: self.current_page} if self.has_next else {}


@PageCursor.register(PageCursorType.OFFSET)
class OffsetCursor(PageCursor):
    def __init__(
        self,
        limit: int = 100,
        offset_param: str = "offset",
        limit_param: str = "limit",
        data_path: str = "results",
    ):
        self.limit = limit
        self.offset = 0
        self.offset_param = offset_param
        self.limit_param = limit_param
        self.data_path = data_path

    def update_state(self, response_body: Any) -> bool:
        if not isinstance(response_body, dict):
            return False
        val: Any = response_body
        for k in self.data_path.split("."):
            val = val.get(k) if isinstance(val, dict) else None
        if isinstance(val, list) and len(val) >= self.limit:
            self.offset += self.limit
            return True
        return False

    def get_params(self) -> dict[str, Any]:
        return {self.offset_param: self.offset, self.limit_param: self.limit}


# -----------------------------------------------------------------------------
# Standalone Paginator Inference Function
# -----------------------------------------------------------------------------


def infer_page_cursor(response_body: Any) -> PageCursor | None:
    """Infers the appropriate paginator type based on sample response structure.

    Returns None if response is a plain list or single object without pagination markers.
    """
    if isinstance(response_body, list) or not isinstance(response_body, dict):
        return None

    # 1. OData Check
    if "@odata.nextLink" in response_body or "odata.nextLink" in response_body:
        return PageCursor.create("odata")

    # 2. Page Number explicit total/page metadata checks
    page_keys = {"page", "current_page", "page_number"}
    total_page_keys = {"total_pages", "page_count", "max_pages"}

    found_page_key = next((k for k in page_keys if k in response_body), None)
    found_total_pages = next((k for k in total_page_keys if k in response_body), None)

    if found_page_key and found_total_pages:
        return PageCursor.create(
            "page_number",
            page_param=found_page_key,
            total_pages_path=found_total_pages,
        )

    # 3. Offset / Limit structural checks
    if "offset" in response_body and ("limit" in response_body or "per_page" in response_body):
        limit_param = "limit" if "limit" in response_body else "per_page"
        return PageCursor.create(
            "offset",
            offset_param="offset",
            limit_param=limit_param,
        )

    # 4. Cursor / Token detection
    cursor_keys = [
        "next_cursor",
        "cursor",
        "next_page_token",
        "paging.cursors.after",
        "next_token",
    ]
    for path in cursor_keys:
        val: Any = response_body
        for k in path.split("."):
            val = val.get(k) if isinstance(val, dict) else None

        if val:
            return PageCursor.create("cursor", cursor_path=path)

    # Fallback: Single-page payload (no paginator required)
    return None
