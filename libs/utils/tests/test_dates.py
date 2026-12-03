from datetime import timedelta

import pytest
from utils.dates import current_timestamp, parse_duration


def test_current_timestamp_naive():
    """GIVEN a request for a timezone-naive current timestamp
    WHEN current_timestamp is called with naive=True
    THEN a timezone-naive datetime object is returned where tzinfo is None
    """
    ts = current_timestamp(naive=True)
    assert ts.tzinfo is None


def test_parse_duration_valid():
    """GIVEN a valid duration string representing minutes ('5m')
    WHEN parse_duration is called
    THEN a timedelta of exactly 300 seconds is returned
    """
    result = parse_duration("5m")
    assert result == timedelta(seconds=300)


def test_parse_duration_invalid_raises_exact_error():
    """GIVEN an invalid duration format string ('invalid')
    WHEN parse_duration is called
    THEN a ValueError is raised with the exact expected error message format
    """
    with pytest.raises(ValueError) as exc_info:
        parse_duration("invalid")
    assert str(exc_info.value) == "Invalid duration format: invalid"
