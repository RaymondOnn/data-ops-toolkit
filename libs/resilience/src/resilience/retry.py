import logging
from collections.abc import Callable, Sequence
from typing import Any, TypeVar

from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

LOG = logging.getLogger("retry")

T = TypeVar("T")


def default_before_sleep_log(retry_state: RetryCallState) -> None:
    """Default logger executed before sleeping for a retry attempt."""
    exc = retry_state.outcome.exception() if retry_state.outcome else None
    next_action = retry_state.next_action
    sleep_time = next_action.sleep if next_action else 0.0

    LOG.warning(
        f"Retry attempt #{retry_state.attempt_number} following error: '{exc}'. "
        f"Waiting {sleep_time:.2f}s before next attempt..."
    )


def build_retrier(
    max_attempts: int = 5,
    min_backoff: float = 0.5,
    max_backoff: float = 30.0,
    jitter: float = 1.0,
    retry_exceptions: Sequence[type[BaseException]] = (Exception,),
    retry_condition: Callable[[BaseException], bool] | None = None,
    before_sleep_cb: Callable[[RetryCallState], None] = default_before_sleep_log,
    reraise: bool = True,
) -> Retrying:
    """Factory creating a general-purpose Tenacity Retrying instance.

    Features exponential backoff with full jitter.
    """
    # 1. Determine the retry predicate/strategy upfront
    if retry_condition is not None:
        retry_strategy = retry_if_exception_predicate(retry_condition)
    else:
        retry_strategy = retry_if_exception_type(tuple(retry_exceptions))

    # 2. Pass `retry` exactly once to Retrying
    return Retrying(
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential_jitter(initial=min_backoff, max=max_backoff, jitter=jitter),
        retry=retry_strategy,
        before_sleep=before_sleep_cb,
        reraise=reraise,
    )


def retry_call(
    fn: Callable[..., T],
    *args: Any,
    retrier: Retrying | None = None,
    **kwargs: Any,
) -> T:
    """Standalone runner application method to retry a direct function invocation.

    Example:
        result = retry_call(fetch_data, arg1, kwarg2=val, retrier=my_retrier)
    """
    retrier_inst = retrier or build_retrier()
    return retrier_inst(fn, *args, **kwargs)


def retryable(
    max_attempts: int = 5,
    min_backoff: float = 0.5,
    max_backoff: float = 30.0,
    retry_exceptions: Sequence[type[BaseException]] = (Exception,),
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """Decorator application method for general functions."""
    retrier = build_retrier(
        max_attempts=max_attempts,
        min_backoff=min_backoff,
        max_backoff=max_backoff,
        retry_exceptions=retry_exceptions,
    )

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        def wrapper(*args: Any, **kwargs: Any) -> T:
            return retrier(fn, *args, **kwargs)

        return wrapper

    return decorator


def retry_if_exception_predicate(predicate: Callable[[BaseException], bool]) -> Any:
    """Internal helper adapting raw boolean predicate functions to tenacity."""
    from tenacity.retry import retry_base

    class _PredicateAdapter(retry_base):
        def __call__(self, retry_state: RetryCallState) -> bool:
            if retry_state.outcome and retry_state.outcome.failed:
                exc = retry_state.outcome.exception()
                if exc is not None:
                    return predicate(exc)
            return False

    return _PredicateAdapter()
