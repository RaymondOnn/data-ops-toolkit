from collections.abc import Mapping
from typing import Any

import msgspec


# 1. Base class setting 'activity' as the discriminator field
class BaseActivityConfig(msgspec.Struct, tag_field="activity", kw_only=True):
    pass


class StepParams(dict[str, Any]):
    """A step's `with:` mapping that remembers which keys the parser read.

    The parser's own reads are the allow-list, so there is no second list to keep in
    sync: after parsing, call reject_unused() and a typo such as `num_worker` fails at
    build time instead of being silently ignored.

    Rules for parsers:
      * read keys with .get() or [] (`in` and .items() are not tracked);
      * read every key unconditionally. A key read only inside a branch that was not
        taken would be reported as unused.
    """

    def __init__(self, data: Mapping[str, Any] | None = None) -> None:
        super().__init__(data or {})
        self._read: set[str] = set()

    def __getitem__(self, key: str) -> Any:
        self._read.add(key)
        return super().__getitem__(key)

    def get(self, key: str, default: Any = None) -> Any:
        self._read.add(key)
        return super().get(key, default)

    def reject_unused(self, activity: str, ignore: frozenset[str] = frozenset({"hooks"})) -> None:
        """Raise if `with:` holds keys the parser never read (`hooks` is read by the builder)."""
        if unused := sorted(set(self) - self._read - ignore):
            raise ValueError(
                f"Unknown key(s) {unused} under 'with:' (activity '{activity}'). "
                f"Keys the '{activity}' parser reads: {sorted(self._read)}"
            )
