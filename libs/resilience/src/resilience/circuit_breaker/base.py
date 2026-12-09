from enum import StrEnum


class CircuitOpen(Exception):
    """Raised when a call is rejected because the circuit is open."""


class BreakerState(StrEnum):
    CLOSED = "CLOSED"  # normal operation
    OPEN = "OPEN"  # service considered down, calls rejected
    HALF_OPEN = "HALF_OPEN"  # one probe call is testing recovery
