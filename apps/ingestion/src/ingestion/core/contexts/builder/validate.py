"""Validate configuration without running anything (cf. `databricks bundle validate`).

    report = validate_config(env="local")            # all jobs
    report = validate_config("local", job_ids=["test_job"])
    print(report.format())
    raise SystemExit(0 if report.ok else 1)

Checks, per environment:
  1. services / app / defaults load and resolve (bad YAML, unknown ${services.x}, bad env);
  2. ExecutionContext decodes strictly (unknown app.yaml keys);
  3. every job and dataset builds (unknown stages and `with:` keys, bad hooks, undefined {name});
  4. every run-time placeholder / expression parses and only uses names that exist at run
     time, and `outputs.<id>` refers to an earlier step (post-hooks: or this one);
  5. routine files referenced by hooks exist and decode;
  6. the built TaskContext survives the JSON round trip workers rely on;
  7. warning: a credential-looking setting that is not a ${secrets.x} reference.

Nothing is written: no workspace directories and no run state. Connectivity, credentials
and secrets are not checked.
"""

import ast
import re
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any, Literal

import msgspec
from ingestion.core.contexts.task import TaskContext
from ingestion.extras.hooks.types import HookAction, HookType
from msgspec import Struct, field
from utils.template import RUNTIME_EXPR, RUNTIME_ROOTS

from . import builder as _b
from .hooks import normalize_hook

Level = Literal["error", "warning"]

_STEP_REF = re.compile(r"\boutputs\.([A-Za-z_]\w*)")
_IDENTITY = {"job_id", "dataset_id", "run_id", "partition_date", "workspace_dir"}
_SIMPLEEVAL_FUNCTIONS = {"int", "float", "str", "rand", "randint"}
_KNOWN_NAMES = RUNTIME_ROOTS | _IDENTITY | _SIMPLEEVAL_FUNCTIONS
_CREDENTIAL_KEY = re.compile(r"(?i)(password|passwd|secret|token|api[_-]?key|access[_-]?key)")


class Issue(Struct, frozen=True):
    level: Level
    where: str  # "env=local" or "job=test_job dataset=orders step=write_orders"
    message: str


class ValidationReport(Struct):
    env: str
    issues: list[Issue] = field(default_factory=list)
    checked: int = 0  # datasets that built

    @property
    def errors(self) -> list[Issue]:
        return [i for i in self.issues if i.level == "error"]

    @property
    def ok(self) -> bool:
        return not self.errors

    def add(self, level: Level, where: str, message: str) -> None:
        self.issues.append(Issue(level, where, message))

    def format(self) -> str:
        lines = [f"Validation for env '{self.env}': {self.checked} dataset(s) built"]
        lines += [f"  {i.level.upper():7} {i.where}: {i.message}" for i in self.issues]
        lines.append("OK" if self.ok else f"FAILED: {len(self.errors)} error(s)")
        return "\n".join(lines)


def _describe(e: Exception) -> str:
    return f"{type(e).__name__}: {' '.join(str(e).split())}"


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def validate_config(
    env: str,
    job_ids: Iterable[str] | None = None,
    config_path: str | None = None,
) -> ValidationReport:
    """Validate startup config, then every dataset of the given jobs (default: all jobs)."""
    report = ValidationReport(env=env)

    try:  # 1-2: nothing else can be checked without these
        builder = _b.TaskContextBuilder(config_path=config_path, env=env)
        builder.build_execution_context(create_dirs=False)
    except Exception as e:
        report.add("error", f"env={env}", _describe(e))
        return report

    jobs_dir = _b.JOB_CONFIG_DIR
    if job_ids:
        jobs = sorted(job_ids)
    elif jobs_dir.is_dir():
        jobs = sorted(p.name for p in jobs_dir.iterdir() if (p / "config.yaml").is_file())
    else:
        jobs = []
        report.add("warning", f"env={env}", f"jobs directory not found: {jobs_dir}")

    for job_id in jobs:
        _validate_job(builder, job_id, report)
    return report


def _validate_job(builder: "_b.TaskContextBuilder", job_id: str, report: ValidationReport) -> None:
    try:
        job_node = _b.add_env_overrides(_b.JOB_CONFIG_DIR / job_id / "config.yaml", builder.env)
        datasets = [str(k) for k in (job_node.get("datasets") or {})]
    except Exception as e:
        report.add("error", f"job={job_id}", _describe(e))
        return
    if not datasets:
        report.add("warning", f"job={job_id}", "no datasets defined")
        return

    for dataset_id in datasets:  # one at a time, so every broken dataset is reported
        where = f"job={job_id} dataset={dataset_id}"
        try:
            (ctx,) = builder.build(job_id, dataset_ids={dataset_id}, run_id="validate")
        except Exception as e:
            report.add("error", where, _describe(e))
            continue
        report.checked += 1
        _check_context(ctx, where, report)


# ---------------------------------------------------------------------------
# Checks on a built TaskContext
# ---------------------------------------------------------------------------


def _check_context(ctx: TaskContext, where: str, report: ValidationReport) -> None:
    try:  # workers receive the context as JSON
        if msgspec.json.decode(msgspec.json.encode(ctx), type=TaskContext) != ctx:
            report.add("error", where, "context changes after a JSON round trip")
    except Exception as e:
        report.add("error", where, f"context cannot be decoded from its JSON: {_describe(e)}")

    _check_credentials(msgspec.to_builtins(ctx), "", where, report)

    step_ids = [s.id for s in ctx.steps]
    for idx, step in enumerate(ctx.steps):
        step_where = f"{where} step={step.id}"
        earlier = set(step_ids[:idx])
        # The activity's own payload exists only after it ran: pre-hooks and the activity's
        # config can reference earlier steps; post-hooks can also reference this step.
        for expr in _placeholders(msgspec.to_builtins(step.config)):
            _check_expr(expr, earlier, step_where, report)
        if step.hooks:
            for phase, actions, known in (
                ("pre", step.hooks.pre, earlier),
                ("post", step.hooks.post, earlier | {step.id}),
            ):
                _check_hooks(actions, known, f"{step_where} {phase}-hook", report)


def _check_hooks(
    actions: Iterable[HookAction],
    known: set[str],
    where: str,
    report: ValidationReport,
    placeholders: bool = True,
) -> None:
    for action in actions:
        if placeholders:  # one pass per top-level hook: to_builtins already includes children
            for expr in _placeholders(msgspec.to_builtins(action)):
                _check_expr(expr, known, where, report)
        if action.if_:  # `if:` is a bare expression
            _check_expr(action.if_, known, where, report)
        _check_routine(action, where, report)
        _check_hooks(action.steps, known, where, report, placeholders=False)  # loop children


def _check_credentials(node: Any, path: str, where: str, report: ValidationReport) -> None:
    """Warn about plaintext credentials: the resolved config is written to disk as JSON."""
    if isinstance(node, dict):
        for key, value in node.items():
            here = f"{path}.{key}" if path else str(key)
            if (
                isinstance(value, str)
                and value
                and _CREDENTIAL_KEY.search(str(key))
                and not value.startswith("secret://")
            ):
                report.add(
                    "warning",
                    where,
                    f"'{here}' looks like a credential but is not a ${{secrets.x}} reference",
                )
            else:
                _check_credentials(value, here, where, report)
    elif isinstance(node, list):
        for i, value in enumerate(node):
            _check_credentials(value, f"{path}[{i}]", where, report)


def _placeholders(node: Any) -> Iterator[str]:
    """Every {{ expression }} found in strings of a nested dict/list."""
    if isinstance(node, str):
        for m in RUNTIME_EXPR.finditer(node):
            yield m.group(1)
    elif isinstance(node, dict):
        for v in node.values():
            yield from _placeholders(v)
    elif isinstance(node, list):
        for v in node:
            yield from _placeholders(v)


def _check_expr(expr: str, known_steps: set[str], where: str, report: ValidationReport) -> None:
    try:
        tree = ast.parse(expr.strip(), mode="eval")
    except SyntaxError as e:
        report.add("error", where, f"invalid expression '{expr}': {e.msg}")
        return

    nodes = [n for n in ast.walk(tree) if isinstance(n, ast.Name)]
    bound = {n.id for n in nodes if isinstance(n.ctx, ast.Store)}  # comprehension variables
    unknown = sorted({n.id for n in nodes if isinstance(n.ctx, ast.Load)} - bound - _KNOWN_NAMES)
    if unknown:
        report.add(
            "error",
            where,
            f"expression '{expr}' uses unknown name(s) {unknown}; "
            f"available: {sorted(RUNTIME_ROOTS | _IDENTITY)}",
        )

    for ref in _STEP_REF.findall(expr):
        if ref not in known_steps:
            report.add(
                "error",
                where,
                f"expression '{expr}' refers to step '{ref}', which is not this step or an "
                f"earlier one in the dataset (known: {sorted(known_steps)})",
            )


def _check_routine(hook: HookAction, where: str, report: ValidationReport) -> None:
    if hook.type != HookType.ROUTINE or not hook.routine_path or "{{" in hook.routine_path:
        return  # not a routine, or the path is only known at run time
    path = Path(hook.routine_path)
    if not path.is_file():
        report.add("error", where, f"routine file not found: {path}")
        return
    try:
        raw = msgspec.yaml.decode(path.read_bytes())
        if not isinstance(raw, list):
            raise TypeError("expected a YAML list of hook actions")
        for action in raw:
            HookAction.from_dict(normalize_hook(action))
    except Exception as e:
        report.add("error", where, f"routine '{path.name}' is invalid: {_describe(e)}")
