from ingestion.core.activities.contracts.activity import Activity
from ingestion.core.activities.types import ActivityConfig  # noqa: F401


def test_stage_registry():
    """Ensure ActivityRegistry registers and resolves stage classes using .get() and .register()."""
    start_cls = Activity.get("start")
    assert start_cls is not None
    assert "start" in Activity.registered_stages()
    assert "extract" in Activity.registered_stages()
    assert "transform" in Activity.registered_stages()
    assert "write" in Activity.registered_stages()


def test_stage_registry_decorator():
    """Ensure ActivityRegistry.register() acts as decorator."""

    @Activity.register("custom_dummy")
    class DummyStage:
        pass

    assert Activity.get("custom_dummy") is DummyStage
    assert "custom_dummy" in Activity.registered_stages()
