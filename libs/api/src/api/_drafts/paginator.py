# import logging
# from collections.abc import Iterator
# from http import HTTPMethod
# from typing import TYPE_CHECKING, Any

# import niquests

# from .cursor import PageCursor, infer_page_cursor

# if TYPE_CHECKING:
#     from api.client import RESTClient

# LOG = logging.getLogger(__name__)


# class Paginator:
#     """Executes an initial request and streams raw payloads across pages."""

#     def __init__(
#         self,
#         client: "RESTClient",
#         path_or_url: str,
#         paginator: PageCursor | None = None,
#         method: HTTPMethod | str = HTTPMethod.GET,
#         base_params: dict[str, Any] | None = None,
#         headers: dict[str, str] | None = None,
#         json_body: dict[str, Any] | None = None,
#         runtime_vars: dict[str, Any] | None = None,
#         max_depth: int = 100,
#     ):
#         self.client = client
#         self.path_or_url = path_or_url
#         self.paginator = paginator
#         self.method = method
#         self.base_params = base_params or {}
#         self.headers = headers
#         self.json_body = json_body
#         self.runtime_vars = runtime_vars or {}
#         self.max_depth = max_depth

#     def _fetch(self, extra_params: dict[str, Any] | None = None) -> niquests.Response:
#         return self.client.request(
#             method=self.method,
#             path_or_url=self.path_or_url,
#             params={**self.base_params, **(extra_params or {})},
#             json_body=self.json_body,
#             headers=self.headers,
#             runtime_vars=self.runtime_vars,
#         )

#     def _fetch_url(self, url: str) -> niquests.Response:
#         # Pre-resolved URL: no params / runtime_vars — they're baked into the URL.
#         return self.client.request(
#             method=self.method,
#             path_or_url=url,
#             json_body=self.json_body,
#             headers=self.headers,
#         )

#     def paginate(self) -> Iterator[Any]:
#         """Yields raw payloads (dicts / lists / bytes) page-by-page."""
#         response = self._fetch()
#         cursor = self.paginator
#         depth = 0

#         while True:
#             if response.is_json:
#                 data = response.json()
#                 yield data
#             else:
#                 data = None
#                 yield response.content

#             if cursor is None and data is not None:
#                 cursor = infer_page_cursor(data)
#             if cursor is None or not cursor.update_state(data):
#                 return

#             if depth >= self.max_depth:
#                 LOG.warning("Hit max pagination depth (%d); halting.", self.max_depth)
#                 return
#             depth += 1

#             next_url = cursor.get_next_url()
#             response = self._fetch_url(next_url) if next_url else self._fetch(cursor.get_params())
