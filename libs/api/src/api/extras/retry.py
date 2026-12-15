"""Retry policy for API calls.

`build_api_retrier` returns a tenacity `Retrying`. Consume it via:
    for attempt in retrier:
        with attempt:
            response = session.request(...)
            validate_status(response)
            return response

This is the pattern `RESTClient.request` uses. There is no separate
decorator: callers with their own request-building logic should structure
it as a retryable block rather than a decorated function.
"""

import logging

import niquests
from api.exceptions import (
    APIConnectionFailed,
    APIResponseFault,
    APIServerFault,
)
from resilience.retry.retry import build_retrier as _build_tenacity_retrier
from tenacity import Retrying

LOG = logging.getLogger("retry.api")

DEFAULT_STATUS_FORCELIST: tuple[int, ...] = (429, 500, 502, 503, 504)


def is_api_retryable_error(
    exc: BaseException,
    status_forcelist: tuple[int, ...] = DEFAULT_STATUS_FORCELIST,
) -> bool:
    """True if the exception is transient and worth retrying.

    Classification:
      - 5xx server errors → retry (server blip)
      - 429 rate limit    → retry (rate-limit etiquette: back off, don't give up)
      - Connection errors → retry (transient network)
      - Everything else   → fail fast (4xx, bad config, invalid URL)
    """
    if isinstance(exc, APIServerFault):
        return True
    if isinstance(exc, APIResponseFault):
        return exc.status_code in status_forcelist
    if isinstance(exc, APIConnectionFailed):
        return True
    return bool(isinstance(exc, (niquests.ConnectionError | niquests.Timeout)))


def build_api_retrier(
    max_attempts: int = 3,
    min_backoff: float = 0.5,
    max_backoff: float = 30.0,
    status_forcelist: tuple[int, ...] = DEFAULT_STATUS_FORCELIST,
    reraise: bool = True,
) -> Retrying:
    """Create a tenacity Retrying for HTTP operations.

    `max_attempts=3` (not 5) is a deliberate choice: after 3 failed attempts
    (0.5s, 1s, 2s backoff ≈ 3.5s total), a failure is almost certainly not
    transient. 5 attempts stretches to ~15s with no improved recovery rate —
    that time is better spent failing and letting the caller decide.

    `reraise=True` propagates the last exception when retries exhaust,
    instead of tenacity's default of swallowing it.
    """

    def _condition(exc: BaseException) -> bool:
        return is_api_retryable_error(exc, status_forcelist=status_forcelist)

    return _build_tenacity_retrier(
        max_attempts=max_attempts,
        min_backoff=min_backoff,
        max_backoff=max_backoff,
        retry_condition=_condition,
        reraise=reraise,
    )
