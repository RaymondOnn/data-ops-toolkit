# shared_utils/utils.py
import importlib
from typing import Any


def import_class(class_path: str, *, base: type | None = None) -> type:
    """Resolve a dotted path to a class object. Always returns a `type`.

    Args:
        class_path: e.g. "my_pkg.strategies.CustomCursor".
        base: optional base class; if given, the resolved class must subclass it.
    """
    if "." not in class_path:
        raise ValueError(f"Expected dotted path, got {class_path!r}")

    module_path, class_name = class_path.rsplit(".", 1)
    try:
        module = importlib.import_module(module_path)
    except ImportError as e:
        raise ImportError(
            f"Cannot import module {module_path!r} for class path {class_path!r}"
        ) from e

    obj: Any = getattr(module, class_name, _MISSING)
    if obj is _MISSING:
        raise AttributeError(f"Module {module_path!r} has no attribute {class_name!r}")
    if not isinstance(obj, type):
        raise TypeError(f"{class_path!r} is not a class (got {type(obj).__name__})")
    if base is not None and not issubclass(obj, base):
        raise TypeError(f"{class_path!r} must subclass {base.__name__}, got {obj.__name__!r}")
    return obj


def import_callable(class_path: str) -> Any:
    """Resolve a dotted path to any callable (class, function, factory).

    Use for strategy fields where both classes and factory functions are valid
    (e.g. `stream_to_disk`, custom Extractors).
    """
    if "." not in class_path:
        raise ValueError(f"Expected dotted path, got {class_path!r}")

    module_path, class_name = class_path.rsplit(".", 1)
    try:
        module = importlib.import_module(module_path)
    except ImportError as e:
        raise ImportError(
            f"Cannot import module {module_path!r} for class path {class_path!r}"
        ) from e

    obj: Any = getattr(module, class_name, _MISSING)
    if obj is _MISSING:
        raise AttributeError(f"Module {module_path!r} has no attribute {class_name!r}")
    if not callable(obj):
        raise TypeError(f"{class_path!r} is not callable")
    return obj


_MISSING: Any = object()
