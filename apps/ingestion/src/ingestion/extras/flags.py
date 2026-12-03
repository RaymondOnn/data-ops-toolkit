"""Feature flags. Imports nothing from ingestion.core: core imports this module, not the reverse."""

import time
from collections.abc import Generator
from contextlib import contextmanager
from typing import Protocol

import msgspec
from loguru import logger

LOG = logger


class FeatureFlags(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    """Centralized management for experimental logic and environment simulations."""

    # Enable service swapping for cost/performance comparison
    benchmark_mode: bool = False
    # Enable shadow writes or environment-specific mocks
    pre_prod_sim: bool = False
    # Toggle step order: Archive -> Load vs Load -> Archive
    archive_first: bool = False
    # Used with benchmark_mode to redirect sinks
    experimental_sink_type: str | None = None

    # --- Migration Flags ---
    # If True, WriteActivity should hit both primary and experimental sinks
    dual_write: bool = False
    # If True, bypass delta logic for full-refresh bulk migration
    migration_mode: bool = False
    # Toggle for Audits: compare against Target instead of Legacy Source
    read_from_target: bool = False

    # Ideas not implemented yet (add the field here, then the YAML key becomes valid):
    #   dry_run, bypass_audit, experimental_config


class HasFlags(Protocol):
    """Anything that carries feature flags, such as TaskContext.

    Declared here so this module never has to import core to name the type.
    """

    flags: FeatureFlags


@contextmanager
def feature_flag(flag_attr: str, context: HasFlags) -> Generator[bool, None, None]:
    """Scope experimental logic on a flag of `context.flags`, with logging and timing.

    An unknown flag name raises instead of quietly reading as False, so a typo in a call
    site is caught the first time it runs.
    """
    if flag_attr not in FeatureFlags.__struct_fields__:
        raise AttributeError(
            f"Unknown feature flag '{flag_attr}'. Known flags: {list(FeatureFlags.__struct_fields__)}"
        )

    is_active = bool(getattr(context.flags, flag_attr))
    start_time = time.perf_counter()

    if is_active:
        LOG.info(f"🚀 Feature Flag '{flag_attr}' active for this block")

    try:
        yield is_active
    finally:
        if is_active:
            duration = time.perf_counter() - start_time
            # Scoped telemetry: perfect for benchmarking the 'Cost' of a new logic path
            LOG.debug(
                f"🏁 Feature block '{flag_attr}' finished",
                duration_ms=round(duration * 1000, 2),
            )
