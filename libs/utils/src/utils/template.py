"""Placeholders.

Config authors write one style, ${...}. The NAME decides when it is filled in:

  before the run   services, env, secrets, job_id, dataset_id, run_id, partition_date, YYYY, MM,
                   DD, workspace_dir, dataset.*, job.*      -> OmegaConf, when the job is built
  during the run   outputs, upstream, vars, hooks, step, loop, params, manifest, context
                                                            -> evaluated here, when the step runs

OmegaConf would fail on a name that only exists at run time, so `defer_runtime()` rewrites
"${upstream.rows}" to "{{ upstream.rows }}" when a file is loaded. `{{ expression }}` can also
be written directly when an operator is needed ("{{ upstream.rows > 0 }}").

As the whole string a placeholder keeps its type ("${upstream.rows}" gives an int); embedded in
text it is converted with str(). Placeholders may nest a build-time one:
"${outputs.extract_${dataset_id}_data.artifact_folder}".
"""

import re
from collections.abc import Mapping
from typing import Any

from simpleeval import simple_eval

# Names that only exist while a step runs.
RUNTIME_ROOTS = frozenset(
    {
        "outputs",
        "upstream",
        "hooks",
        "vars",
        "manifest",
        "context",
        "step",
        "loop",
        "params",
    }
)

# {{ expr }}; the expression cannot contain '}}', so "{{ a }} and {{ b }}" is two expressions.
RUNTIME_EXPR = re.compile(r"\{\{\s*((?:(?!\}\}).)+?)\s*\}\}", re.DOTALL)
_DOTTED_NAME = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*")
_RUNTIME_START = re.compile(r"\$\{\s*(?:" + "|".join(sorted(RUNTIME_ROOTS)) + r")\b")


class TemplateInvalid(ValueError):
    """A placeholder or expression could not be resolved."""


def lookup(scope: Mapping[str, Any], path: str) -> Any:
    """Walk a dotted path through nested mappings. Raises KeyError when a part is missing."""
    node: Any = scope
    for part in path.split("."):
        if not isinstance(node, Mapping) or part not in node:
            raise KeyError(path)
        node = node[part]
    return node


def _text(value: Any) -> str:
    return "" if value is None else str(value)


# ---------------------------------------------------------------------------
# Load time: ${runtime.name} -> {{ runtime.name }}
# ---------------------------------------------------------------------------


def _closing_brace(s: str, open_idx: int) -> int:
    """Index of the '}' matching the '{' at open_idx, counting nested braces; -1 if unbalanced."""
    depth = 0
    for j in range(open_idx, len(s)):
        if s[j] == "{":
            depth += 1
        elif s[j] == "}":
            depth -= 1
            if depth == 0:
                return j
    return -1


def _defer_string(s: str) -> str:
    out: list[str] = []
    i = 0
    while m := _RUNTIME_START.search(s, i):
        start = m.start()
        if start > 0 and s[start - 1] == "\\":  # \${...} is OmegaConf's escape for literal text
            out.append(s[i : start + 2])
            i = start + 2
            continue
        end = _closing_brace(s, start + 1)
        if end < 0:  # unbalanced: leave it for OmegaConf to report
            break
        out.append(s[i:start])
        out.append("{{ " + s[start + 2 : end].strip() + " }}")
        i = end + 1
    out.append(s[i:])
    return "".join(out)


def defer_runtime(node: Any) -> Any:
    """Rewrite run-time ${...} placeholders to {{ ... }}, recursing through dicts and lists.

    Everything else (${services.x}, ${job_id}, ${env:X,d}) is left for OmegaConf.
    """
    if isinstance(node, str):
        return _defer_string(node) if "${" in node else node
    if isinstance(node, dict):
        return {k: defer_runtime(v) for k, v in node.items()}
    if isinstance(node, list):
        return [defer_runtime(v) for v in node]
    return node


# ---------------------------------------------------------------------------
# Run time: {{ expression }}
# ---------------------------------------------------------------------------


def evaluate(expr: str, scope: Mapping[str, Any]) -> Any:
    """Evaluate one expression. A dotted name is a direct lookup; anything else is simpleeval.

    Hook `if:` values are bare expressions and go through here too.
    """
    expr = expr.strip()
    try:
        if _DOTTED_NAME.fullmatch(expr):
            try:
                return lookup(scope, expr)
            except KeyError:
                pass  # may be True / False / None; simple_eval reports a real unknown name
        return simple_eval(expr, names=scope)
    except Exception as e:
        raise TemplateInvalid(f"Cannot evaluate '{expr}': {e!r}") from e


def render_runtime(target: Any, scope: Mapping[str, Any]) -> Any:
    """Evaluate {{ expr }} placeholders, recursing through dicts and lists."""
    if isinstance(target, str):
        if whole := RUNTIME_EXPR.fullmatch(target.strip()):
            return evaluate(whole.group(1), scope)
        return RUNTIME_EXPR.sub(lambda m: _text(evaluate(m.group(1), scope)), target)
    if isinstance(target, dict):
        return {k: render_runtime(v, scope) for k, v in target.items()}
    if isinstance(target, list):
        return [render_runtime(v, scope) for v in target]
    return target
