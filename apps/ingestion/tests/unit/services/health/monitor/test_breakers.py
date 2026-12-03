"""Tests for the per-service DistributedBreaker registry."""

import threading
from collections.abc import Iterator
from typing import TYPE_CHECKING

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ingestion.services.health.monitor import breakers

if TYPE_CHECKING:
    from resilience.circuit_breaker.distributed import DistributedBreaker


@pytest.fixture(autouse=True)
def _clear_registry() -> Iterator[None]:
    """Reset the module registry between tests."""
    breakers._breakers.clear()
    breakers._PER_SERVICE.clear()
    yield
    breakers._breakers.clear()
    breakers._PER_SERVICE.clear()


def test_same_name_returns_same_instance() -> None:
    """GIVEN an empty registry
    WHEN I ask for clickhouse twice
    THEN both calls return the same object.
    """
    a = breakers.breaker_for("clickhouse")
    b = breakers.breaker_for("clickhouse")
    assert a is b


def test_different_names_return_distinct_instances() -> None:
    """GIVEN an empty registry
    WHEN I ask for clickhouse and postgres
    THEN the two breakers are distinct.
    """
    assert breakers.breaker_for("clickhouse") is not breakers.breaker_for("postgres")


def test_lookup_is_case_insensitive() -> None:
    """GIVEN a breaker registered for clickhouse
    WHEN I query with CLICKHOUSE
    THEN the same breaker is returned.
    """
    a = breakers.breaker_for("clickhouse")
    assert breakers.breaker_for("CLICKHOUSE") is a


def test_default_configuration_applied() -> None:
    """GIVEN no overrides
    WHEN I build a breaker
    THEN threshold, timeout, and tracked exceptions match the defaults.
    """
    b = breakers.breaker_for("clickhouse")
    assert b.failure_limit == 3
    assert b.timeout == 300
    assert ConnectionError in b.tracked_exceptions
    assert TimeoutError in b.tracked_exceptions


def test_configure_overrides_threshold_for_one_service() -> None:
    """GIVEN an override for postgres only
    WHEN I build both breakers
    THEN only postgres uses the override.
    """
    breakers.configure("postgres", failure_threshold=5)
    assert breakers.breaker_for("postgres").failure_limit == 5
    assert breakers.breaker_for("clickhouse").failure_limit == 3


def test_configure_after_construction_has_no_effect() -> None:
    """GIVEN a breaker already built with defaults
    WHEN I then call configure
    THEN the existing breaker keeps its original threshold.
    """
    b = breakers.breaker_for("clickhouse")
    breakers.configure("clickhouse", failure_threshold=10)
    assert b.failure_limit == 3
    assert breakers.breaker_for("clickhouse") is b


@settings(max_examples=50, deadline=None)
@given(
    name=st.text(
        min_size=1,
        max_size=15,
        alphabet=st.characters(whitelist_categories=("L", "N")),
    ),
    threshold=st.integers(min_value=1, max_value=10),
)
def test_configure_then_build_uses_override(name: str, threshold: int) -> None:
    """GIVEN a per-service override
    WHEN I build the breaker
    THEN its threshold equals the override.
    """
    breakers._breakers.clear()
    breakers._PER_SERVICE.clear()
    breakers.configure(name, failure_threshold=threshold)
    assert breakers.breaker_for(name).failure_limit == threshold


def test_concurrent_lookups_yield_one_instance() -> None:
    """GIVEN ten threads racing to build the clickhouse breaker
    WHEN all lookups finish
    THEN exactly one instance was created.
    """
    results: list[DistributedBreaker] = []
    lock = threading.Lock()

    def worker() -> None:
        b = breakers.breaker_for("clickhouse")
        with lock:
            results.append(b)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len({id(b) for b in results}) == 1
