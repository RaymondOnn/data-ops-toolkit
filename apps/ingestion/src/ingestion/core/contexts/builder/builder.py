"""Configuration builder for task contexts with hierarchical resolution.

Uses OmegaConf for hierarchical YAML loading, deep merging and interpolation.

Load order (see Config.load):
    1. services.yaml   needs nothing
    2. app.yaml        needs the services (${services.<name>})
    3. defaults.yaml   merged with the job config per dataset in build()
    jobs/<job_id>/config.yaml is loaded on every build() call.

Each file is add_env_overrides ``default <- <env>`` into a fresh root and resolved against
a root that also holds the services, so ``${services.clickhouse}`` is an ordinary
OmegaConf node reference and no global state is involved.
"""

import json
import re
from collections import ChainMap, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import msgspec
from ingestion.core.activities import parse_activity_config
from ingestion.core.activities.types import ActivityType
from ingestion.core.contexts.execution import ExecutionContext, ExecutionMode
from ingestion.core.contexts.step import StepContext
from ingestion.core.contexts.task import START_STEP_ID, TaskContext
from ingestion.extras.flags import FeatureFlags
from ingestion.utils.constants import (
    APP_CONFIG_ROOT,
    APP_CURRENT_ENV,
    STRIP_TZ_FOR_DB,
)
from loguru import logger
from omegaconf import DictConfig, OmegaConf
from utils.dates import current_timestamp

from .hooks import parse_hooks
from .placeholders import prepare, register_env_resolver, resolve
from .template import build_context_variables, resolve_relative_paths
from .utils import format_partition_date, partition_datetime

LOG = logger
DEFAULT_CONFIG_PATH = APP_CONFIG_ROOT / "defaults.yaml"
APP_CONFIG_PATH = APP_CONFIG_ROOT / "app.yaml"
SERVICES_CONFIG_PATH = APP_CONFIG_ROOT / "services.yaml"
JOB_CONFIG_DIR = APP_CONFIG_ROOT / "jobs"
DEFAULT_WORKSPACE_DIR = "./.workspace"

# Step ids are used as ${outputs.<id>.<field>} in placeholders, so they must be identifiers.
_STEP_ID = re.compile(r"[A-Za-z_]\w*")

register_env_resolver()  # ${env:NAME} / ${env:NAME,default}

# app.yaml keys that configure a run (ExecutionContext) rather than the application
# (AppConfig). Everything else in app.yaml is decoded strictly into AppConfig, whose
# field names match the yaml keys.
_RUN_KEYS = frozenset(
    {
        "ray_mode",
        "always_on",
        "code_pex_path",
        "deps_pex_path",
        "disable_self_healing",
        "stop_at_ts",
        "drain_timeout_secs",
        "max_retries",
    }
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _dec_hook(typ: type, obj: Any) -> Any:
    """msgspec.convert hook: YAML strings -> pathlib.Path (not a native msgspec type)."""
    if typ is Path:
        return Path(obj)
    raise NotImplementedError(f"Cannot convert {obj!r} to {typ}")


def _parse_activity(value: str, where: str) -> ActivityType:
    """YAML `call:` -> ActivityType member. `start` is implicit, never a YAML step."""
    try:
        activity = ActivityType.from_string(value)  # case-insensitive; error lists the valid ones
    except ValueError as e:
        raise ValueError(f"{where}: {e}") from None
    if activity is ActivityType.START:
        raise ValueError(f"{where}: 'start' is implicit and cannot be used as a step")
    return activity


def _scoped_overrides(
    overrides: dict[str, Any] | None, job_id: str, dataset_id: str
) -> dict[str, Any]:
    """CLI overrides for one dataset, most specific first.

    `job.dataset:key=v` (the fully qualified id) > `dataset:key=v` > `key=v`. A dataset id is
    only unique within its job, so the unqualified scope also hits same-named datasets of
    other jobs.
    """
    if not overrides:
        return {}
    return dict(
        ChainMap(
            overrides.get(f"{job_id}.{dataset_id}", {}),
            overrides.get(dataset_id, {}),
            overrides.get("_global", {}),
        )
    )


def _apply_cli_overrides(node: DictConfig, overrides: dict[str, Any]) -> None:
    """Apply CLI overrides on top of the merged config: CLI > dataset > job > app defaults.

    A key is a dotted path into the dataset config (`mode`, `feature_flags.archive_first`).
    `calls.<activity>.<param>` sets <param> on every step that calls <activity>: by now the
    `calls` defaults are merged into each step's `with:`, so that is where it must land to
    beat a value the dataset set on the step itself.
    """
    for key, value in overrides.items():
        head, _, rest = key.partition(".")
        activity, _, param = rest.partition(".")
        if head == "calls" and activity and param:
            for step in node.get("steps") or []:
                if step.get("call") == activity:
                    OmegaConf.update(step, f"with.{param}", value, force_add=True)
        else:
            OmegaConf.update(node, key, value, force_add=True)


def _coerce_override(raw: str) -> Any:
    """CLI '--set' value -> bool / None / number / list / dict, else the raw string.

    JSON rules keep '007' and '2026-01-05' as strings (YAML would turn the date
    into a date object); true/false/none stay case-insensitive.
    """
    low = raw.lower()
    if low in {"true", "false", "none"}:
        return {"true": True, "false": False, "none": None}[low]
    try:
        return json.loads(raw)
    except ValueError:
        return raw


def parse_cli_overrides(settings: list[str] | None) -> dict[str, Any]:
    """Parse CLI '--set' options into scoped overrides.

    Format:
        - Global: key=value
        - Scoped: dataset:key=value

    Returns:
        {"_global": {...}, "dataset_name": {...}}
    """
    result: dict[str, Any] = {"_global": {}}
    if not settings:
        return result

    for item in settings:
        if "=" not in item:
            continue

        key, raw_value = item.split("=", 1)
        key = key.strip()
        raw: str = raw_value.strip()

        coerced = _coerce_override(raw)

        if ":" in key:
            scope, actual_key = key.split(":", 1)
            scope = scope.strip()
            if scope not in result:
                result[scope] = {}
            result[scope][actual_key.strip()] = coerced
        else:
            result["_global"][key] = coerced

    return result


def generate_run_id() -> str:
    """Generate a unique run ID."""
    from ingestion.utils.common import short_hash

    timestamp = current_timestamp(naive=STRIP_TZ_FOR_DB).strftime("%Y%m%d-%H%M%S")
    return f"{timestamp}-{short_hash(8)}"


# ---------------------------------------------------------------------------
# Config loading
# ---------------------------------------------------------------------------


def _load_yaml_config(path: Path) -> DictConfig:
    """Load a YAML file into an OmegaConf DictConfig."""
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: '{path.resolve()}'")
    loaded = OmegaConf.load(path)
    if not isinstance(loaded, DictConfig):
        raise TypeError(f"Expected YAML at '{path}' to load into a DictConfig")
    return loaded


def add_env_overrides(path: Path, env: str, *, allow_secrets: bool = False) -> DictConfig:
    """Load a YAML file and merge its 'default' section with the `env` section.

    Priority (highest wins): env-specific > default. A missing section is treated as empty.
    The result is a fresh root, not linked to the file's tree, so absolute interpolations such
    as ${workspace_dir} resolve against the merged config. Run-time names are deferred and
    ${secrets.x} is rewritten (services.yaml only); see placeholders.prepare().
    """
    raw = _load_yaml_config(path)
    merged = OmegaConf.merge(raw.get("default") or {}, raw.get(env) or {})
    prepared = prepare(
        OmegaConf.to_container(merged), source=path.name, allow_secrets=allow_secrets
    )
    fresh = OmegaConf.create(prepared)
    assert isinstance(fresh, DictConfig), "Expected DictConfig from merge"
    return fresh


def _node_as_dict(node: DictConfig) -> dict[str, Any]:
    """A node as a plain dict with its placeholders untouched."""
    out = OmegaConf.to_container(node)
    assert isinstance(out, dict)
    return {str(k): v for k, v in out.items()}


@dataclass(frozen=True)
class Config:
    """Everything loaded at startup, in dependency order."""

    services: DictConfig
    defaults: DictConfig  # merged with job/dataset sections in build(), resolved there
    app: dict[str, Any]  # fully resolved

    @classmethod
    def load(cls, app_path: Path, env: str) -> "Config":
        # 1. Services need nothing. Each service gets its own name as `name`.
        services = add_env_overrides(SERVICES_CONFIG_PATH, env, allow_secrets=True)
        for name in services:
            node = services[name]
            if OmegaConf.is_dict(node) and "name" not in node:
                node["name"] = str(name)

        # 2. App settings need the services (meta_db.connection: ${services.clickhouse}).
        app_cfg = add_env_overrides(app_path, env)
        if "workspace_dir" not in app_cfg:
            app_cfg["workspace_dir"] = DEFAULT_WORKSPACE_DIR
        app = resolve_relative_paths(resolve(app_cfg, {"services": services}, where=app_path.name))

        # 3. Defaults are add_env_overrides now, but resolved per dataset after merging.
        return cls(
            services=services,
            defaults=add_env_overrides(DEFAULT_CONFIG_PATH, env),
            app=app,
        )


# ---------------------------------------------------------------------------
# TaskContextBuilder
# ---------------------------------------------------------------------------


class TaskContextBuilder:
    """Builds task contexts from hierarchical OmegaConf configuration sources."""

    def __init__(self, config_path: str | None = None, env: str = APP_CURRENT_ENV):
        self.config_path = Path(config_path) if config_path else APP_CONFIG_PATH
        self.env = env

        LOG.info(f"Loading config from: {self.config_path}")
        self.cfg = Config.load(self.config_path, env)

        # Resolve template strings (e.g. {workspace_dir}/.cache/...)
        self.app_settings: dict[str, Any] = self.cfg.app

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def build_execution_context(
        self, mode: ExecutionMode = ExecutionMode.NORMAL, *, create_dirs: bool = True
    ) -> ExecutionContext:
        """Build the global ExecutionContext from resolved application settings.

        app.yaml is split into run settings (``_RUN_KEYS``) and application settings.
        Decoding is strict: an app.yaml key that neither ExecutionContext nor AppConfig
        defines raises instead of being ignored. Absent or null keys use the struct defaults.
        """
        s = {k: v for k, v in self.app_settings.items() if v is not None}  # `key:` -> default

        workspace = Path(s.pop("workspace_dir", DEFAULT_WORKSPACE_DIR)).expanduser().resolve()
        if create_dirs:
            workspace.mkdir(parents=True, exist_ok=True)

        run = {k: s.pop(k) for k in _RUN_KEYS & s.keys()}
        if "ray_mode" in run:
            run["ray_mode"] = str(run["ray_mode"]).lower()

        app_fields = {**s, "workspace_dir": str(workspace), "env": self.env}
        return msgspec.convert(
            {**run, "execution_mode": mode.value, "app": app_fields},
            ExecutionContext,
            strict=False,
            dec_hook=_dec_hook,
        )

    def build(
        self,
        job_id: str,
        dataset_ids: set[str] | str | None = None,
        partition_date: str | None = None,
        overrides: dict[str, Any] | None = None,
        run_id: str | None = None,
    ) -> list[TaskContext]:
        """Build all task contexts for a given job and its datasets.

        Args:
            job_id: The identifier for the job.
            dataset_ids: Optional filter for a specific dataset or set of datasets.
            partition_date: Optional override for the partition date.
            overrides: Optional key-value overrides from the CLI (parse_cli_overrides output).
            run_id: Optional fixed run ID (used by daemon for resume).

        Returns:
            list[TaskContext]: A list of populated, fully resolved context objects,
            in the order the datasets appear in the job config.

        Raises:
            KeyError: If a requested dataset is not defined in the job config.
        """
        dataset_ids = {dataset_ids} if isinstance(dataset_ids, str) else (dataset_ids or set())

        LOG.debug(f"Building contexts for job={job_id}, dataset={dataset_ids}")

        # 1. Load the job config: 'default' <- env layer, as a fresh root
        job_node = add_env_overrides(JOB_CONFIG_DIR / job_id / "config.yaml", self.env)

        # 2. Pull job-level and dataset sections as OmegaConf nodes
        job_node_section: DictConfig = job_node.get("job") or OmegaConf.create({})
        all_datasets_node: DictConfig = job_node.get("datasets") or OmegaConf.create({})
        all_dataset_keys = [str(k) for k in all_datasets_node]  # YAML order

        if dataset_ids and (missing := dataset_ids - set(all_dataset_keys)):
            raise KeyError(
                f"Dataset(s) {sorted(missing)} not found in job '{job_id}'. "
                f"Available: {all_dataset_keys}"
            )
        target_ids = [k for k in all_dataset_keys if not dataset_ids or k in dataset_ids]

        job_section = _node_as_dict(job_node_section)

        contexts = []
        for ds_id in target_ids:
            ds_node: DictConfig = all_datasets_node.get(ds_id) or OmegaConf.create({})

            # 3. Deep-merge in precedence order using OmegaConf natively:
            #    app defaults  <  job config  <  dataset config  (CLI overrides: step 5)
            merged_node = OmegaConf.merge(self.cfg.defaults, job_node_section, ds_node)
            if not isinstance(merged_node, DictConfig):
                raise TypeError(f"Expected merged node for dataset '{ds_id}' to be a DictConfig")

            # 4. Inject 'calls' activity templates into each step's 'with' block
            #    (done on the DictConfig before converting to plain dict)
            calls_node: DictConfig = merged_node.pop("calls", OmegaConf.create({}))
            steps_node = merged_node.get("steps")
            if calls_node and steps_node:
                for step in steps_node:
                    call_name = step.get("call")
                    if call_name and call_name in calls_node:
                        step["with"] = OmegaConf.merge(
                            calls_node[call_name], step.get("with") or {}
                        )

            # 5. CLI overrides win over everything the files say. `is_backfill` is a control
            #    flag (see _build_dataset_context), not a config key.
            cli = {
                k: v
                for k, v in _scoped_overrides(overrides, job_id, ds_id).items()
                if k != "is_backfill"
            }
            _apply_cli_overrides(merged_node, cli)

            # 6. Values every placeholder may need are known before anything is resolved
            resolved_run_id = run_id or generate_run_id()
            spec = _node_as_dict(merged_node.get("partition_spec") or OmegaConf.create({}))
            partition_dt = partition_datetime(
                spec,
                override=partition_date,
                timezone=self.app_settings.get("timezone"),
            )
            partition_text = format_partition_date(partition_dt, spec)
            scope = build_context_variables(
                services=self.cfg.services,
                job_id=job_id,
                dataset_id=ds_id,
                run_id=resolved_run_id,
                partition_date=partition_text,
                partition_dt=partition_dt,
                workspace_dir=self.app_settings.get("workspace_dir", ""),
                dataset={
                    k: v
                    for k, v in _node_as_dict(merged_node).items()
                    if k not in {"steps", "calls"}
                },
                job=job_section,
            )

            # 7. Resolve every ${...} in one pass (run-time names were deferred when the files
            #    were loaded), then make path settings absolute
            merged_dict = resolve_relative_paths(
                resolve(merged_node, scope, where=f"job '{job_id}' dataset '{ds_id}'")
            )
            LOG.trace(f"Merged config for '{ds_id}': {merged_dict}")

            ctx = self._build_dataset_context(
                job_id=job_id,
                dataset_id=ds_id,
                run_id=resolved_run_id,
                partition_date=partition_text,
                merged_config=merged_dict,
                overrides=overrides,
            )
            contexts.append(ctx)

        LOG.debug(f"Built {len(contexts)} contexts")
        return contexts

    # ------------------------------------------------------------------
    # Internal resolution helpers
    # ------------------------------------------------------------------

    def _build_dataset_context(
        self,
        *,
        job_id: str,
        dataset_id: str,
        run_id: str,
        partition_date: str,
        merged_config: dict[str, Any],
        overrides: dict[str, Any] | None = None,
    ) -> TaskContext:
        """Build a single TaskContext from the fully resolved config dict."""
        final_dict = merged_config

        # Build typed StepContext list
        raw_steps: list[dict[str, Any]] = final_dict.get("steps", [])
        built_steps: list[StepContext] = []
        activity_counts: defaultdict[ActivityType, int] = defaultdict(int)
        seen_step_ids: set[str] = set()

        for raw_step in raw_steps:
            call_name = raw_step.get("call")
            activity_type = _parse_activity(
                call_name or "",
                where=(
                    f"Job '{job_id}', dataset '{dataset_id}', "
                    f"step {(raw_step.get('id') or call_name)!r}"
                ),
            )

            activity_counts[activity_type] += 1
            step_id = raw_step.get("id") or re.sub(
                r"\W",
                "_",
                (
                    f"{activity_type.value}_{dataset_id}_data"
                    if activity_counts[activity_type] == 1
                    else f"{activity_type.value}_{activity_counts[activity_type]}"
                ),
            )
            if (
                not _STEP_ID.fullmatch(step_id)
                or step_id == START_STEP_ID
                or step_id in seen_step_ids
            ):
                raise ValueError(
                    f"Job '{job_id}', dataset '{dataset_id}': invalid step id {step_id!r}. "
                    "Ids must be unique identifiers (letters, digits, underscore; not 'start') "
                    "so they can be referenced as ${outputs.<id>.<field>}."
                )
            seen_step_ids.add(step_id)

            built_steps.append(
                StepContext(
                    id=step_id,
                    activity_type=activity_type,
                    config=parse_activity_config(
                        activity_type=activity_type,
                        step=raw_step,
                        context=final_dict,
                    ),
                    hooks=parse_hooks((raw_step.get("with") or {}).get("hooks")),
                )
            )

        # CLI overrides: dataset-scoped then global
        ctx_overrides = _scoped_overrides(overrides, job_id, dataset_id)

        # is_backfill is injected by BackfillScheduler via the _global overrides dict.
        is_backfill: bool = bool(ctx_overrides.pop("is_backfill", False))

        return TaskContext(
            steps=built_steps,
            run_id=run_id,
            job_id=job_id,
            dataset_id=dataset_id,
            partition_date=partition_date,
            from_step=final_dict.get("from_step", "start"),
            to_step=final_dict.get("to_step", ""),
            mode=final_dict.get("mode"),
            update_key=final_dict.get("update_key"),
            primary_keys=final_dict.get("primary_keys", []),
            is_backfill=is_backfill,
            expires_at=final_dict.get("expires_at"),
            overrides=ctx_overrides,
            extras=final_dict.get("extras", {}),
            flags=msgspec.convert(final_dict.get("feature_flags") or {}, FeatureFlags),
        )
