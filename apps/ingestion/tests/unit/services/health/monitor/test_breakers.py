import pytest
from ingestion.services.health.service.breakers import (
    ServiceBreakerRegistry,
    configure_service_breakers,
    get_service_breakers,
    reset_for_testing,
)
from resilience.circuit_breaker import BreakerPolicy, CircuitOpen, MemoryBreakerStore
from resilience.circuit_breaker.base import BreakerState

FAST = BreakerPolicy(failure_threshold=1, cooldown_secs=100, failure_debounce_secs=0)


@pytest.fixture(autouse=True)
def _clean():
    reset_for_testing()
    yield
    reset_for_testing()


def failing():
    raise ConnectionError("down")


def test_registry_returns_one_breaker_per_case_insensitive_name():
    """
    GIVEN a Breakers registry
    WHEN the same service is requested as 'billing' and 'BILLING'
    THEN the same breaker instance is returned
    """
    registry = ServiceBreakerRegistry(MemoryBreakerStore())
    assert registry.get_breaker("billing") is registry.get_breaker("BILLING")


def test_per_service_policy_overrides_default():
    """
    GIVEN a registry with a custom policy for 'Billing'
    WHEN breakers are requested for 'billing' and for an unconfigured service
    THEN 'billing' gets the custom policy and the other gets the default
    """
    registry = ServiceBreakerRegistry(MemoryBreakerStore(), policies={"Billing": FAST})
    assert registry.get_breaker("billing").policy == FAST
    assert registry.get_breaker("other").policy.failure_threshold == 3


def test_tracked_exceptions_trip_only_the_failing_service():
    """
    GIVEN a strict policy for 'billing' and the default policy for 'other'
    WHEN each service has one tracked failure
    THEN 'billing' rejects its next call without running it, and 'other' is unaffected
    """
    registry = ServiceBreakerRegistry(MemoryBreakerStore(), policies={"billing": FAST})
    with pytest.raises(ConnectionError):
        registry.get_breaker("billing").call(failing)
    with pytest.raises(CircuitOpen):
        registry.get_breaker("billing").call(failing)
    with pytest.raises(ConnectionError):
        registry.get_breaker("other").call(failing)  # still CLOSED (threshold 3)


def test_reset_closes_an_open_circuit():
    """
    GIVEN a tripped circuit for 'billing'
    WHEN the registry resets 'Billing' (e.g. after a passing health probe)
    THEN the next call is allowed through instead of raising CircuitOpen
    """
    registry = ServiceBreakerRegistry(MemoryBreakerStore(), policies={"billing": FAST})
    with pytest.raises(ConnectionError):
        registry.get_breaker("billing").call(failing)
    registry.reset_breaker("Billing")
    assert registry.get_breaker("billing").call(lambda: "ok") == "ok"


def test_get_service_breakers_requires_configuration():
    """
    GIVEN a process where configure_service_breakers has not been called
    WHEN get_service_breakers is called
    THEN a clear RuntimeError is raised
    """
    with pytest.raises(RuntimeError, match="configure_service_breakers"):
        get_service_breakers()


def test_configure_service_breakers_is_idempotent_and_rejects_a_different_directory(
    tmp_path,
):
    """
    GIVEN a process already configured for one health directory
    WHEN configure_service_breakers is called again with the same directory, then a different one
    THEN the same registry is returned, then ValueError is raised
    """
    first = configure_service_breakers(tmp_path)
    assert configure_service_breakers(tmp_path) is first and get_service_breakers() is first
    with pytest.raises(ValueError):
        configure_service_breakers(tmp_path / "elsewhere")


def test_workers_in_one_process_share_state_through_the_store(tmp_path):
    """
    GIVEN a configured process and a service that trips its circuit
    WHEN the circuit state is read from the shared store
    THEN it is OPEN, as another component on the same store would see
    """
    registry = configure_service_breakers(tmp_path)
    registry._policies["db"] = FAST  # one-failure policy for this test only
    with pytest.raises(ConnectionError):
        registry.get_breaker("db").call(failing)
    assert registry._store.get("db").state is BreakerState.OPEN
