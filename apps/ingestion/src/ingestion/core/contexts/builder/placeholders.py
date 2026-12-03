"""Load-time placeholder handling for the builder. The rules are in utils/template.py.

prepare()   run on every YAML file as it is loaded: defers run-time names, handles secrets
resolve()   one OmegaConf pass over a dataset's config; everything known before the run
guard       fails on the old {name} style, which nothing expands any more
"""

import os
import re
from collections.abc import Iterator, Mapping
from typing import Any

from omegaconf import DictConfig, OmegaConf
from omegaconf.errors import OmegaConfBaseException
from utils.template import RUNTIME_ROOTS, defer_runtime

# ${secrets.NAME} -> the internal secret://NAME reference. It must stay unresolved: the
# resolved config is written to disk as JSON, and ServiceFactory reads secrets when a
# connection is opened.
_SECRET = re.compile(r"\$\{\s*secrets\.([\w.\-]+)\s*\}")

# Names that were {name} before ${name}, plus run-time names written in the old single braces.
_OLD_NAMES = (
    "job_id", "dataset_id", "run_id", "partition_date", "YYYY", "MM", "DD", "workspace_dir",
    "dataset", "job", "steps", *sorted(RUNTIME_ROOTS),
)  # fmt: skip
_OLD_STYLE = re.compile(r"(?<![{$])\{((?:" + "|".join(_OLD_NAMES) + r")(?:\.[\w.]+)?)\}(?!\})")
_MISSING_KEY = re.compile(r"Interpolation key '([^']+)' not found")


# ---------------------------------------------------------------------------
# env resolver: ${env:NAME} / ${env:NAME,default}
# ---------------------------------------------------------------------------


def _env(name: str, default: Any = None) -> Any:
    value = os.environ.get(name)
    if value is not None:
        return value
    if default is not None:
        return default
    raise KeyError(f"environment variable '{name}' is not set and has no default")


def register_env_resolver() -> None:
    """Register ${env:...}. Stateless, so registering once at import time is safe."""
    # The installed OmegaConf names its non-deprecated entry point register_resolver.
    register = getattr(OmegaConf, "register_resolver", None) or OmegaConf.register_new_resolver
    register("env", _env, replace=True)


# ---------------------------------------------------------------------------
# prepare: run on every file as it is loaded
# ---------------------------------------------------------------------------


def prepare(container: Any, *, source: str, allow_secrets: bool) -> Any:
    """Make a freshly loaded config safe for OmegaConf.

    Run-time names become {{ ... }}; ${secrets.X} becomes secret://X (services.yaml only).
    """
    return _encode_secret_references(defer_runtime(container), source, allow_secrets)


def _encode_secret_references(node: Any, source: str, allow_secrets: bool) -> Any:
    if isinstance(node, str):
        if not _SECRET.search(node):
            return node
        if not allow_secrets:
            raise ValueError(
                f"{source}: ${{secrets.x}} is only allowed in services.yaml ({node!r})"
            )
        if not (whole := _SECRET.fullmatch(node.strip())):
            raise ValueError(f"{source}: ${{secrets.x}} must be the whole value, got {node!r}")
        return f"secret://{whole.group(1)}"
    if isinstance(node, dict):
        return {k: _encode_secret_references(v, source, allow_secrets) for k, v in node.items()}
    if isinstance(node, list):
        return [_encode_secret_references(v, source, allow_secrets) for v in node]
    return node


# ---------------------------------------------------------------------------
# resolve: one pass for everything known before the run
# ---------------------------------------------------------------------------


def resolve(cfg: DictConfig, scope: Mapping[str, Any], *, where: str = "") -> dict[str, Any]:
    """Resolve every ${...} in `cfg` against `scope` and return a plain dict.

    `scope` holds the names a placeholder may use (services, job_id, dataset, ...). Only the
    keys of `cfg` are converted, so a service nobody references is never resolved and cannot
    break startup.
    """
    root = OmegaConf.merge(dict(scope), cfg)
    assert isinstance(root, DictConfig)  # merge() is typed ListConfig | DictConfig
    out: dict[str, Any] = {}
    try:
        for key in cfg:
            value = root[key]
            out[str(key)] = (
                OmegaConf.to_container(value, resolve=True) if OmegaConf.is_config(value) else value
            )
    except OmegaConfBaseException as e:
        raise ValueError(_explain(e, scope, where)) from None
    guard_old_syntax(out, where)
    return out


def _explain(e: Exception, scope: Mapping[str, Any], where: str) -> str:
    message = " ".join(str(e).split())
    hint = ""
    if m := _MISSING_KEY.search(message):
        if m.group(1).split(".")[0] == "steps":
            hint = " ('steps' was renamed 'outputs')"
        else:
            hint = f" Names available here: {sorted(scope)}."
    return f"{where + ': ' if where else ''}{message}{hint}"


def _flatten_node(node: Any, path: str = "") -> Iterator[tuple[str, str]]:
    if isinstance(node, str):
        yield path, node
    elif isinstance(node, dict):
        for k, v in node.items():
            yield from _flatten_node(v, f"{path}.{k}" if path else str(k))
    elif isinstance(node, list):
        for i, v in enumerate(node):
            yield from _flatten_node(v, f"{path}[{i}]")


def guard_old_syntax(node: Any, where: str = "") -> None:
    """Fail on {name} placeholders: nothing expands them any more, so they would stay as text."""
    for path, text in _flatten_node(node):
        if m := _OLD_STYLE.search(text):
            raise ValueError(
                f"{where + ': ' if where else ''}'{m.group(0)}' at '{path}': placeholders are "
                f"written ${{...}} now, e.g. ${{{m.group(1)}}}"
            )
