import logging
from http import HTTPMethod
from pathlib import Path
from typing import Any

import msgspec
import niquests
from utils.packages import import_class

from .auth import AuthConfig, BaseAuth
from .exceptions import APIConnectionFailed, raise_for_api_status
from .extras.retry import build_api_retrier
from .hooks import Hooks, NoOpHooks
from .types import Request

LOG = logging.getLogger("apiconnector.client")

DEFAULT_HEADERS: dict[str, str] = {
    "Accept": "application/json",
    "User-Agent": "APIConnector/1.0",
}


def _parse_method(method: HTTPMethod | str) -> HTTPMethod:
    if isinstance(method, HTTPMethod):
        return method
    try:
        return HTTPMethod(method.upper())
    except ValueError as e:
        raise ValueError(f"Unsupported HTTP method '{method}'.") from e


class RetryConfig(msgspec.Struct, kw_only=True):
    max_retries: int = 5
    backoff_factor: float = 0.5
    status_forcelist: tuple[int, ...] = (429, 500, 502, 503, 504)
    validate_status: bool = True


class ClientConfig(msgspec.Struct, kw_only=True):
    timeout: tuple[float, float] = (5.0, 30.0)
    proxies: dict[str, str] | None = None
    verify: bool | str = True


class RESTClient:
    """Low-level REST client: auth, headers, params, retries, streaming."""

    def __init__(
        self,
        base_url: str,
        auth: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        retry_config: dict[str, Any] | RetryConfig | None = None,
        client_config: dict[str, Any] | ClientConfig | None = None,
        session: niquests.Session | None = None,  # test hook
        hooks: Hooks | None = None,
        retrier: Any = None,  # For testing only
    ):
        self.base_url = base_url.rstrip("/")
        self.global_headers = headers or {}
        self.hooks = hooks or NoOpHooks()

        self.retry_cfg = (
            retry_config
            if isinstance(retry_config, RetryConfig)
            else msgspec.convert(retry_config or {}, type=RetryConfig)
        )
        self.client_cfg = (
            client_config
            if isinstance(client_config, ClientConfig)
            else msgspec.convert(client_config or {}, type=ClientConfig)
        )

        self.session = session or niquests.Session()
        if self.client_cfg.proxies:
            self.session.proxies.update(self.client_cfg.proxies)
        self.session.verify = self.client_cfg.verify

        self.retrier = build_api_retrier(
            max_attempts=self.retry_cfg.max_retries,
            min_backoff=self.retry_cfg.backoff_factor,
            status_forcelist=tuple(self.retry_cfg.status_forcelist),
            # raise_on_status=self.retry_cfg.raise_on_status,
        )

        if auth:
            self._setup_auth(auth)

    def _setup_auth(self, auth_dict):
        auth_config = msgspec.convert(auth_dict, type=AuthConfig)

        if auth_config.type == "custom_python":
            if not auth_config.class_path:
                raise ValueError("Custom auth strategy requires 'class_path'.")
            auth_instance = import_class(auth_config.class_path, base=BaseAuth)(
                config=auth_config,
            )
        else:
            auth_instance = BaseAuth.create(auth_config.type, config=auth_config)

        self.session.auth = auth_instance

    # ---------------------------------------------------------------- URL/headers/params
    def resolve_url_path(
        self, path_template: str, runtime_vars: dict[str, Any] | None = None
    ) -> tuple[str, set[str]]:
        runtime_vars = runtime_vars or {}
        consumed: set[str] = set()
        resolved = path_template

        import re

        for key in set(re.findall(r"\{([a-zA-Z0-9_]+)\}", path_template)):
            if key not in runtime_vars:
                raise ValueError(f"Missing path parameter '{key}' for '{path_template}'")
            resolved = resolved.replace(f"{{{key}}}", str(runtime_vars[key]))
            consumed.add(key)

        if resolved.startswith(("http://", "https://")):
            return resolved, consumed
        return (
            f"{self.base_url}{resolved if resolved.startswith('/') else '/' + resolved}",
            consumed,
        )

    def build_headers(
        self,
        endpoint_headers: dict[str, Any] | None = None,
        runtime_vars: dict[str, Any] | None = None,
        override_headers: dict[str, Any] | None = None,
    ) -> dict[str, str]:
        runtime_vars = runtime_vars or {}
        merged: dict[str, Any] = {
            **DEFAULT_HEADERS,
            **self.global_headers,
            **(endpoint_headers or {}),
            **(override_headers or {}),
        }
        out: dict[str, str] = {}
        for k, v in merged.items():
            if isinstance(v, str) and "{" in v:
                try:
                    out[k] = v.format(**runtime_vars)
                except KeyError as e:
                    raise ValueError(f"Missing variable for header '{k}'") from e
            else:
                out[k] = str(v)
        return out

    def build_params(
        self,
        base_params: dict[str, Any] | None = None,
        runtime_vars: dict[str, Any] | None = None,
        pagination_params: dict[str, Any] | None = None,
        consumed_path_keys: set[str] | None = None,
    ) -> dict[str, Any]:
        runtime_vars = runtime_vars or {}
        consumed_path_keys = consumed_path_keys or set()
        final: dict[str, Any] = {}

        for k, v in (base_params or {}).items():
            if k in consumed_path_keys:
                continue
            if isinstance(v, str) and "{" in v:
                try:
                    final[k] = v.format(**runtime_vars)
                except KeyError as e:
                    raise ValueError(f"Missing variable for query param '{k}'") from e
            else:
                final[k] = v

        for k, v in runtime_vars.items():
            if k not in consumed_path_keys and k not in final:
                final[k] = v

        final.update(pagination_params or {})
        return final

    # ---------------------------------------------------------------- request
    def request(
        self,
        method: HTTPMethod | str,
        path_or_url: str,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        data: Any = None,
        headers: dict[str, str] | None = None,
        stream: bool = False,
        runtime_vars: dict[str, Any] | None = None,
        auth: BaseAuth | None = None,  # NEW: per-request override
    ) -> niquests.Response:
        http_method = _parse_method(method)
        url, consumed = self.resolve_url_path(path_or_url, runtime_vars)
        request_headers = self.build_headers(override_headers=headers, runtime_vars=runtime_vars)
        request_params = self.build_params(
            base_params=params, runtime_vars=runtime_vars, consumed_path_keys=consumed
        )
        LOG.debug("HTTP %s -> %r | params=%r", http_method.value, url, request_params)

        resolved_req = Request(
            method=http_method,
            path_or_url=url,
            params=request_params,
            headers=request_headers,
            json_body=json_body,
            runtime_vars=runtime_vars or {},
            auth=auth,
            stream=stream,
        )

        for idx, attempt in enumerate(self.retrier):
            attempt_number = idx + 1
            with attempt:
                self.hooks.on_request(resolved_req)
                try:
                    kwargs: dict[str, Any] = {}
                    if auth is not None:
                        kwargs["auth"] = auth
                    response = self.session.request(
                        method=http_method.value,
                        url=url,
                        params=request_params,
                        json=json_body,
                        data=data,
                        headers=request_headers,
                        timeout=self.client_cfg.timeout,
                        stream=stream,
                        **kwargs,
                    )
                except niquests.RequestException as err:
                    # Hook fires before retry decision — sees every transient failure.
                    self.hooks.on_retry(resolved_req, err, attempt_number)
                    raise APIConnectionFailed(
                        f"Network failure on {http_method.value} {url}",
                        url=url,
                        cause=err,
                    ) from err

                if response.status_code is not None:
                    self.hooks.on_response(resolved_req, response.status_code)

                if self.retry_cfg.validate_status:
                    try:
                        raise_for_api_status(response)
                    except Exception as err:
                        self.hooks.on_retry(resolved_req, err, attempt_number)
                        response.close()
                        raise
                return response

        # Unreachable: with-attempt either returns or raises.
        raise APIConnectionFailed(f"Request to '{url}' failed after retries.")

    # ---------------------------------------------------------------- shortcuts
    def get(self, path_or_url: str, **kwargs) -> niquests.Response:
        return self.request(HTTPMethod.GET, path_or_url, **kwargs)

    def post(self, path_or_url: str, **kwargs) -> niquests.Response:
        return self.request(HTTPMethod.POST, path_or_url, **kwargs)

    def put(self, path_or_url: str, **kwargs) -> niquests.Response:
        return self.request(HTTPMethod.PUT, path_or_url, **kwargs)

    def delete(self, path_or_url: str, **kwargs) -> niquests.Response:
        return self.request(HTTPMethod.DELETE, path_or_url, **kwargs)

    def download_file(
        self, path_or_url: str, destination_path: str, chunk_size: int = 8192, **kwargs
    ) -> str:
        kwargs["stream"] = True
        with (
            self.get(path_or_url, **kwargs) as response,
            Path(destination_path).open("wb") as f,
        ):
            for chunk in response.iter_content(chunk_size=chunk_size):
                if chunk:
                    f.write(chunk)
        return destination_path

    def ping(
        self,
        endpoint_path: str = "",
        method: HTTPMethod | str = HTTPMethod.HEAD,
        runtime_vars: dict[str, Any] | None = None,
        timeout: float = 5.0,
    ) -> bool:
        """Single-attempt reachability check: True if the host answers with anything below 500.

        Deliberately bypasses the retrier so a probe stays fast.
        """
        try:
            url, _ = self.resolve_url_path(endpoint_path, runtime_vars)
            response = self.session.request(
                method=_parse_method(method).value,
                url=url,
                headers=self.build_headers(runtime_vars=runtime_vars),
                timeout=timeout,
            )
        except (niquests.RequestException, ValueError):
            return False
        status = response.status_code
        response.close()
        return status is not None and status < 500

    def send(self, req: Request) -> niquests.Response:
        """Send a pre-built Request. Single entrypoint for all higher layers."""
        return self.request(
            method=req.method,
            path_or_url=req.path_or_url,
            params=dict(req.params),
            json_body=req.json_body,
            headers=dict(req.headers),
            runtime_vars=dict(req.runtime_vars),
            stream=req.stream,
            auth=req.auth,
        )
