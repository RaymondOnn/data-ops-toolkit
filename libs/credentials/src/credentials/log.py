"""Log masking utilities for sensitive data.

Notes for app developers
------------------------
This package never configures logging. Wire the filter in your app's logging
setup, on the *handlers*::

    handler = logging.StreamHandler()
    handler.addFilter(SecretMasker())

Attach it to handlers, not loggers: a logger's filters are not applied to
records propagated up from child loggers, so secrets could leak through them.

Masking is a safety net, not a guarantee. It cannot catch values that are
transformed (base64, partial slices) before being logged.
"""

import logging
import urllib.parse

# Global registry of values to mask
_masked_values: set[str] = set()

# Registering very short values would mask unrelated text everywhere.
_MIN_LENGTH = 4


def mask_in_logs(value: str) -> None:
    """Register a value (and its URL-encoded form) to be masked in log output.

    Empty or very short values are ignored on purpose. For dict secrets,
    register each sensitive field rather than the JSON blob.
    """
    if not value or len(value) < _MIN_LENGTH:
        return
    _masked_values.add(value)
    _masked_values.add(urllib.parse.quote_plus(value))


def is_masked(value: str) -> bool:
    """Check if a value is registered for masking."""
    return value in _masked_values


class SecretMasker(logging.Filter):
    """Log filter that masks registered secret values."""

    def filter(self, record: logging.LogRecord) -> bool:
        # Pre-render the traceback so it can be masked too; Formatter reuses
        # record.exc_text when it is already set.
        if record.exc_info and not record.exc_text:
            record.exc_text = logging.Formatter().formatException(record.exc_info)

        record.msg = self._mask(record.getMessage())
        record.args = ()  # msg is already fully formatted
        if record.exc_text:
            record.exc_text = self._mask(record.exc_text)
        return True

    @staticmethod
    def _mask(text: str) -> str:
        # Snapshot (another thread may register while we iterate) and replace
        # longest first so a secret containing another secret is fully masked.
        for secret in sorted(_masked_values, key=len, reverse=True):
            if secret in text:
                text = text.replace(secret, "[MASKED]")
        return text
