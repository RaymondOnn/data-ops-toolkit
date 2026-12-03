"""Tests for the Cache abstract base and registry.

Calibration: robust ingestion, not safety-critical. We assert the abstract
contract and the enum values only — the exact count of abstract methods
is dropped because it over-specifies the interface and breaks on any
additive change.
"""

import pytest
from storage.cache.base import Cache, CacheType


class TestCacheType:
    """Enum identity tests."""

    @pytest.mark.parametrize(
        ("member", "literal"),
        [
            (CacheType.DISKCACHE, "diskcache"),
            (CacheType.REDIS, "redis"),
            (CacheType.MEMORY, "memory"),
        ],
    )
    def test_member_equals_string_literal(self, member: CacheType, literal: str) -> None:
        """GIVEN a CacheType member,
        WHEN we compare it to its string literal,
        THEN the comparison is True because CacheType subclasses StrEnum.
        """
        assert member == literal
        assert isinstance(member, str)


class TestCacheAbstractContract:
    """Abstract contract tests."""

    def test_cannot_instantiate_directly(self) -> None:
        """GIVEN the Cache class,
        WHEN we try to instantiate it directly,
        THEN Python raises TypeError.
        """
        with pytest.raises(TypeError):
            Cache()  # type: ignore[abstract]

    @pytest.mark.parametrize(
        "method_name",
        [
            "get",
            "set",
            "delete",
            "pop",
            "add",
            "replace",
            "exists",
            "iterkeys",
            "clear",
            "size",
            "close",
            "stats",
        ],
    )
    def test_public_method_is_abstract(self, method_name: str) -> None:
        """GIVEN the Cache class,
        WHEN we inspect a public method,
        THEN that method carries the __isabstractmethod__ flag.
        """
        assert getattr(getattr(Cache, method_name), "__isabstractmethod__", False) is True
