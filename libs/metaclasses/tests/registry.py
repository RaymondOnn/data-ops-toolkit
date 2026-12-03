from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st
from metaclasses.registry import (
    ClassRegistry,
    FunctionRegistry,
    Registry,
    load_from_directory,
    load_package_modules,
)


def test_class_registry_registration_and_creation():
    """GIVEN a custom ClassRegistry subclass and a decorated class
    WHEN the class is retrieved or instantiated via create
    THEN the exact expected class is resolved and instantiates successfully with arguments
    """

    class DummyRegistry(ClassRegistry):
        pass

    DummyRegistry.clear_registry()

    @DummyRegistry.register("custom_key")
    class SamplePlugin:
        def __init__(self, value: int):
            self.value = value

    try:
        resolved_cls = DummyRegistry.get_class("custom_key")
        assert resolved_cls is SamplePlugin

        instance = DummyRegistry.create("custom_key", value=100)
        assert isinstance(instance, SamplePlugin)
        assert instance.value == 100
    finally:
        DummyRegistry.clear_registry()


def test_class_registry_duplicate_key_raises_exact_error():
    """GIVEN a ClassRegistry with an already registered key
    WHEN a second class attempts registration with the exact same key
    THEN a KeyError is raised with the precise error message format
    """

    class UniqueRegistry(ClassRegistry):
        pass

    UniqueRegistry.clear_registry()

    @UniqueRegistry.register("my_key")
    class FirstClass:
        pass

    try:
        with pytest.raises(KeyError) as exc_info:

            @UniqueRegistry.register("my_key")
            class SecondClass:
                pass

        assert (
            str(exc_info.value) == "'Key \\'my_key\\' already registered in UniqueRegistry.'"
            or "Key 'my_key' already registered in UniqueRegistry." in str(exc_info.value)
        )
    finally:
        UniqueRegistry.clear_registry()


def test_class_registry_missing_key_raises_informative_error():
    """GIVEN a ClassRegistry containing specific registered keys
    WHEN an unregistered key is requested via get_class
    THEN a KeyError is raised detailing the exact missing key and available keys
    """

    class InspectRegistry(ClassRegistry):
        pass

    InspectRegistry.clear_registry()

    @InspectRegistry.register("alpha")
    class AlphaClass:
        pass

    try:
        with pytest.raises(KeyError) as exc_info:
            InspectRegistry.get_class("beta")
        err_msg = str(exc_info.value)
        assert "'beta' not found in InspectRegistry" in err_msg
        assert "'alpha'" in err_msg
    finally:
        InspectRegistry.clear_registry()


def test_function_registry_invocation():
    """GIVEN a FunctionRegistry subclass and a registered function
    WHEN invoke is called with arguments
    THEN the function executes correctly and returns the expected result
    """

    class MathRegistry(FunctionRegistry):
        pass

    MathRegistry.clear_registry()

    @MathRegistry.register("add_ten")
    def compute(x: int) -> int:
        return x + 10

    try:
        result = MathRegistry.invoke("add_ten", 5)
        assert result == 15
    finally:
        MathRegistry.clear_registry()


@given(
    name=st.text(
        alphabet=st.characters(whitelist_categories=("Lu", "Ll")),
        min_size=3,
        max_size=10,
    )
)
def test_registry_auto_key_generation_property(name):
    """GIVEN a CamelCase class name string generated randomly
    WHEN Registry._generate_key is invoked with auto_key=True
    THEN it correctly converts CamelCase to snake_case without altering string length invariants
    """

    class TempRegistry(Registry):
        auto_key = True

    generated = TempRegistry._generate_key(name)
    # Property invariant: snake_case length must be greater than or equal to original length
    assert len(generated) >= len(name)
    assert generated == generated.lower()


def test_load_package_modules_invalid_raises_value_error():
    """GIVEN a non-package module or object dot-path
    WHEN load_package_modules is called
    THEN a ValueError is raised specifying that the module is not a package
    """
    with pytest.raises(ValueError) as exc_info:
        load_package_modules(
            "math"
        )  # 'math' is a standard module, not a package with subpackages/path
    assert "is not a package" in str(exc_info.value)


def test_load_from_directory_invalid_path_raises_value_error():
    """GIVEN a non-existent directory path
    WHEN load_from_directory is called
    THEN a ValueError is raised stating it is not a valid directory
    """
    with pytest.raises(ValueError) as exc_info:
        load_from_directory(Path("/non/existent/path/12345"), "dummy.pkg")
    assert "is not a valid directory" in str(exc_info.value)
