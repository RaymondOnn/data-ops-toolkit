from typing import Any

from ingestion.extras.hooks.types import ActivityHooks, HookAction


def normalize_hook(raw: dict[str, Any]) -> dict[str, Any]:
    """YAML hook mapping -> HookAction field names (flattens from:/to:, drops nulls)."""
    out = {k: v for k, v in raw.items() if v is not None}
    for prefix in ("from", "to"):
        block = out.pop(prefix, None)
        if block is None:
            continue
        if not isinstance(block, dict):
            label = raw.get("id") or raw.get("type")
            raise TypeError(
                f"Hook '{label}': '{prefix}' must be a mapping with 'connection' and/or "
                f"'path', got {type(block).__name__}"
            )
        out.update({f"{prefix}_{k}": v for k, v in block.items() if v is not None})
    if "steps" in out:
        out["steps"] = [normalize_hook(s) if isinstance(s, dict) else s for s in out["steps"]]
    return out


# def _parse_single_hook_action(
#     action: dict[str, Any], context_variables: dict[str, Any]
# ) -> HookAction:
#     """Render build-time placeholders, then decode strictly (see HookAction.from_dict)."""
#     from .template import resolve_strings
#     return HookAction.from_dict(resolve_strings(dict(action), context_variables))


def parse_hooks(hook_config: dict[str, Any] | None) -> ActivityHooks:
    """Decode a step's `hooks:` mapping (`pre` / `post` lists) into typed, validated hooks.

    Placeholders are already resolved or deferred by the time a config reaches here.
    """
    if not hook_config:
        return ActivityHooks()
    return ActivityHooks(
        pre=[HookAction.from_dict(normalize_hook(a)) for a in hook_config.get("pre") or []],
        post=[HookAction.from_dict(normalize_hook(a)) for a in hook_config.get("post") or []],
    )
