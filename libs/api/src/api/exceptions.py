from typing import Any, ClassVar

import niquests
from errors import Error, ErrorDisposition, ErrorDomain, InvalidData


class SchemaDriftDetected(InvalidData):
    pass


class APIFault(Error):
    """Base exception for all API Connector errors."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.TERMINAL
    domain: ClassVar[ErrorDomain] = ErrorDomain.INFRA

    def __init__(self, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}

    def __str__(self) -> str:
        if self.details:
            return f"{self.message} | Details: {self.details}"
        return self.message


class APIConnectionFailed(APIFault):
    """Raised when network, DNS, or socket-level connection fails."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.TRANSIENT

    def __init__(self, message: str, url: str | None = None, cause: Exception | None = None):
        details = {"url": url} if url else {}
        if cause:
            details["cause"] = str(cause)
        super().__init__(message, details=details)
        self.url = url
        self.cause = cause


class APIResponseFault(APIFault):
    """Base exception for non-2xx HTTP responses."""

    def __init__(
        self,
        message: str,
        status_code: int | None = None,
        response: niquests.Response | None = None,
    ):
        self.status_code = status_code
        self.response = response
        self.payload = self._extract_payload(response)

        details: dict[str, Any] = {"status_code": status_code}
        if response is not None:
            details["url"] = response.url
            if self.payload:
                details["response_body"] = self.payload

        super().__init__(message, details=details)

    @staticmethod
    def _extract_payload(response: niquests.Response | None) -> Any:
        if response is None:
            return None
        try:
            return response.json()
        except Exception:
            return response.text[:500] if response.text else None


# -----------------------------------------------------------------------------
# 4xx Client Errors
# -----------------------------------------------------------------------------


class APIClientFault(APIResponseFault):
    """Base for 4xx HTTP client errors."""


class APIAuthFailed(APIClientFault):
    """Raised for 401 Unauthorized responses."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.AUTH


class APIPermissionDenied(APIClientFault):
    """Raised for 403 Forbidden responses."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.AUTH


class APIResourceNotFound(APIClientFault):
    """Raised for 404 Not Found responses."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.CONFIG


class APIRateLimited(APIClientFault):
    """Raised for 429 Too Many Requests responses."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.TRANSIENT

    def __init__(
        self,
        message: str,
        status_code: int = 429,
        response: niquests.Response | None = None,
        retry_after: float | None = None,
    ):
        self.retry_after = retry_after or self._extract_retry_after(response)
        super().__init__(message, status_code=status_code, response=response)
        if self.retry_after is not None:
            self.details["retry_after"] = self.retry_after

    @staticmethod
    def _extract_retry_after(response: niquests.Response | None) -> float | None:
        if response is None:
            return None
        header = response.headers.get("Retry-After")
        if header:
            try:
                return float(header)
            except ValueError:
                pass
        return None


# -----------------------------------------------------------------------------
# 5xx Server & Parsing Errors
# -----------------------------------------------------------------------------


class APIServerFault(APIResponseFault):
    """Base for 5xx HTTP server errors."""

    disposition: ClassVar[ErrorDisposition] = ErrorDisposition.TRANSIENT


class APIPayloadInvalid(APIFault):
    """Raised when parsing or decoding response content fails."""

    domain: ClassVar[ErrorDomain] = ErrorDomain.DATA

    def __init__(self, message: str, raw_content: Any = None, cause: Exception | None = None):
        details = {}
        if cause:
            details["cause"] = str(cause)
        super().__init__(message, details=details)
        self.raw_content = raw_content
        self.cause = cause


# -----------------------------------------------------------------------------
# HTTP Status Code Mapper
# -----------------------------------------------------------------------------


def raise_for_api_status(response: niquests.Response) -> None:
    """Evaluates niquests.Response and raises structured custom API exception if non-2xx."""
    status_code = response.status_code
    if status_code is None or status_code < 400:
        return

    url = response.url or "unknown_url"
    msg = f"HTTP {status_code} Error while requesting '{url}'"

    if status_code == 401:
        raise APIAuthFailed(msg, status_code=status_code, response=response)
    if status_code == 403:
        raise APIPermissionDenied(msg, status_code=status_code, response=response)
    if status_code == 404:
        raise APIResourceNotFound(msg, status_code=status_code, response=response)
    if status_code == 429:
        raise APIRateLimited(msg, status_code=status_code, response=response)
    if 400 <= status_code < 500:
        raise APIClientFault(msg, status_code=status_code, response=response)
    if status_code >= 500:
        raise APIServerFault(msg, status_code=status_code, response=response)

    raise APIResponseFault(msg, status_code=status_code, response=response)
