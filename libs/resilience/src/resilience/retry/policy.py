"""Retry policy: a small value object with no tenacity dependency.

Used by the task executor (re-enqueue with `next_attempt_ts`) and, via
`resilience.retry.build_retrier`, by in-process tenacity retriers.

A msgspec Struct (not a dataclass) so that config decoding is strict:
msgspec ignores unknown fields on dataclasses, so a typo such as `max_retry: 5`
in YAML would silently fall back to the default.
"""

import random

from msgspec import Struct


class RetryPolicy(Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """How many times, and how long to wait, before retrying a transient failure.

    `max_retries` counts retries AFTER the first attempt (Databricks semantics):
    max_retries=3 allows up to 4 total attempts.
    """

    max_retries: int = 3
    min_backoff: float = 0.5
    max_backoff: float = 30.0
    multiplier: float = 2.0
    jitter: float = 0.0  # extra uniform(0, jitter) seconds, same meaning as tenacity

    def __post_init__(self) -> None:
        if (
            self.max_retries < 0
            or self.min_backoff <= 0
            or self.jitter < 0
            or self.multiplier < 1
            or self.max_backoff < self.min_backoff
        ):
            raise ValueError(f"Invalid retry policy: {self}")

    def allows(self, retries_used: int) -> bool:
        """True if another retry is permitted after `retries_used` retries so far."""
        return retries_used < self.max_retries

    def delay(self, retries_used: int, hint: float | None = None) -> float:
        """Seconds to wait before the next retry; always within [0, max_backoff].

        `hint` (e.g. an exception's own "retry in N seconds") acts as a minimum.
        """
        backoff = self.min_backoff * self.multiplier**retries_used + random.uniform(0, self.jitter)
        return min(self.max_backoff, max(backoff, hint or 0.0))
