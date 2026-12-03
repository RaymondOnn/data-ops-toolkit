"""Build-time scope for ${...} placeholders, and absolute paths for path-valued settings."""

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pendulum

# Keys whose string value is a local filesystem path. Workers may start in a different
# working directory, so these are made absolute at build time. Nothing else is touched:
# guessing from the value ("contains a slash") rewrote timezones ("Asia/Singapore"),
# null markers ("N/A", ".") and SQL ("a/b"). Add a key here when a new path setting appears.
PATH_KEYS = frozenset(
    {
        "workspace_dir",
        "directory",
        "secrets_json",
        "url",
        "routine_path",
        "code_pex_path",
        "deps_pex_path",
    }
)


def _to_full_path(value: str) -> str:
    if not value.strip() or "://" in value or value.startswith("arn:"):
        return value  # blank, or a URL / s3:// / secret:// / ARN rather than a local path
    return str(Path(value).expanduser().resolve())


def resolve_relative_paths(node: Any) -> Any:
    """Make the value of every PATH_KEYS key absolute, recursing through dicts and lists."""
    if isinstance(node, dict):
        return {
            k: (
                _to_full_path(v)
                if k in PATH_KEYS and isinstance(v, str)
                else resolve_relative_paths(v)
            )
            for k, v in node.items()
        }
    if isinstance(node, list):
        return [resolve_relative_paths(v) for v in node]
    return node


def build_context_variables(
    *,
    services: Mapping[str, Any],
    job_id: str,
    dataset_id: str,
    run_id: str,
    partition_date: str,
    partition_dt: pendulum.DateTime,
    workspace_dir: str,
    dataset: dict[str, Any],
    job: dict[str, Any],
) -> dict[str, Any]:
    """The names a ${...} placeholder can use when a dataset's config is resolved.

    `dataset` and `job` are the UNRESOLVED config of this dataset (without steps/calls) and of
    the job section, so ${dataset.destination} and ${job.source} read the config directly.
    {YYYY}{MM}{DD} come from the partition date, not the wall clock, so a rerun or a
    backfill of the same partition always produces the same names.
    """
    return {
        "services": services,
        "workspace_dir": str(workspace_dir),
        "job_id": job_id,
        "dataset_id": dataset_id,
        "run_id": run_id,
        "partition_date": partition_date,
        "YYYY": f"{partition_dt.year:04d}",
        "MM": f"{partition_dt.month:02d}",
        "DD": f"{partition_dt.day:02d}",
        "dataset": dataset,
        "job": job,
    }
