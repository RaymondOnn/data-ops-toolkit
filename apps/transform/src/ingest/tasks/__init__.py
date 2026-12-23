from .acquire import acquire
from .load import load
from .parse import parse
from .preload import preload
from .prepare import prepare
from .wrapup import wrapup

TASK_REGISTRY = {
    "prepare": prepare,
    "acquire": acquire,
    "parse": parse,
    "preload": preload,
    "load": load,
    "wrapup": wrapup,
}

TASK_ORDER = ["prepare", "acquire", "parse", "preload", "load", "wrapup"]


__all__ = [
    "acquire",
    "load",
    "parse",
    "preload",
    "prepare",
    "wrapup",
]
