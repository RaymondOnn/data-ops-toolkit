"""Non-fatal warning records and accumulator for partial success."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from errors.base import ErrorDomain

__all__ = [
    "WarningCollector",
    "WarningRecord",
]

_EMPTY_DETAILS: Mapping[str, object] = MappingProxyType({})


@dataclass(frozen=True)
class WarningRecord:
    """Immutable record of a single non-fatal issue."""

    layer: str
    code: str
    message: str
    domain: ErrorDomain = ErrorDomain.DATA
    count: int = 1
    details: Mapping[str, object] = field(default_factory=lambda: _EMPTY_DETAILS)

    def __post_init__(self) -> None:
        if self.count < 1:
            raise ValueError("Warning count must be at least 1.")
        if not isinstance(self.details, MappingProxyType):
            object.__setattr__(self, "details", MappingProxyType(dict(self.details)))


class WarningCollector:
    """Accumulates non-fatal warnings across pipeline layers."""

    def __init__(self) -> None:
        self._items: list[WarningRecord] = []

    def add(self, warning: WarningRecord) -> None:
        """Append a pre-built warning record."""
        self._items.append(warning)

    def record(
        self,
        layer: str,
        code: str,
        message: str,
        *,
        domain: ErrorDomain = ErrorDomain.DATA,
        count: int = 1,
    ) -> WarningRecord:
        """Create and store a new warning record."""
        item = WarningRecord(
            layer=layer,
            code=code,
            message=message,
            domain=domain,
            count=count,
        )
        self._items.append(item)
        return item

    @property
    def warnings(self) -> tuple[WarningRecord, ...]:
        """Return an immutable snapshot of recorded warnings."""
        return tuple(self._items)

    @property
    def has_warnings(self) -> bool:
        """Return True when at least one warning exists."""
        return bool(self._items)

    @property
    def total_count(self) -> int:
        """Return the sum of occurrence counts across all warnings."""
        return sum(item.count for item in self._items)
