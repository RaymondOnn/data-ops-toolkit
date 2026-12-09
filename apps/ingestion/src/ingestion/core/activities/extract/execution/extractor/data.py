from abc import abstractmethod
from collections.abc import Generator, Sequence
from contextlib import suppress
from typing import Any

import polars as pl
import ray
from ingestion.core.activities.extract.execution.base import (
    ExtractContext,
    Extractor,
    T_Source,
)
from ingestion.core.activities.extract.execution.schema import apply_schema_contract
from ingestion.core.activities.extract.execution.streaming import (
    enforce_limit_and_yield,
)
from ingestion.extras.quarantine.gate import annotate, evaluate, quarantine_apply
from loguru import logger

LOG = logger


def flatten_df(df: pl.DataFrame, flatten_val: int) -> pl.DataFrame:
    """Recursively unnest Polars Struct columns up to `flatten_val` depth.

    flatten_val = -1  → skip flattening
    flatten_val =  0  → unlimited depth
    flatten_val =  N  → N levels
    """
    if flatten_val == -1:
        return df

    # Best-effort JSON-string decode: only touch strings whose first non-null
    # value looks like a JSON object. Not guaranteed; str.json_decode failures
    # are suppressed so mixed-type columns pass through unchanged.
    json_like_cols = []
    for col in df.columns:
        if df.schema[col] != pl.String:
            continue
        first = df[col].drop_nulls().first()
        if isinstance(first, str) and first.strip().startswith("{"):
            json_like_cols.append(col)
    if json_like_cols:
        with suppress(Exception):
            df = df.with_columns(
                [pl.col(c).str.json_decode(dtype=pl.Unknown) for c in json_like_cols]
            )

    max_depth = float("inf") if flatten_val == 0 else flatten_val
    depth = 0
    while depth < max_depth:
        struct_cols = [
            c
            for c, dtype in zip(df.columns, df.dtypes, strict=False)
            if isinstance(dtype, pl.Struct)
        ]
        if not struct_cols:
            break
        df = df.with_columns(
            [
                pl.col(c).struct.field(name).alias(f"{c}_{name}")
                for c in struct_cols
                for name in df[c].struct.fields
            ]
        ).drop(struct_cols)
        depth += 1
    return df


def detect_null_pks(
    df: pl.DataFrame,
    primary_keys: list[str] | None,
) -> tuple[pl.DataFrame, list[str]]:
    """Annotate rows with any null primary key. Returns (annotated, identity_cols)."""
    identity = [pk for pk in (primary_keys or []) if pk in df.columns]
    if not identity or df.is_empty():
        return df, []
    any_null = pl.any_horizontal([pl.col(pk).is_null() for pk in identity])
    which_null = pl.concat_str(
        [pl.when(pl.col(pk).is_null()).then(pl.lit(pk)).otherwise(pl.lit(None)) for pk in identity],
        separator=", ",
        ignore_nulls=True,
    )
    reason = pl.concat_str([pl.lit("NULL_PRIMARY_KEY: "), which_null])
    return annotate(df, any_null, reason), identity


def process_chunk(
    chunk: pl.DataFrame | dict[str, Any] | list[Any],
    ctx: ExtractContext,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Normalize → flatten → schema → PK → business rules. Returns (clean, quarantine)."""

    def _normalize_pks(pks: str | list[str] | None) -> list[str]:
        """Coerce a single-PK string or list into a list. Empty → empty list."""
        if not pks:
            return []
        if isinstance(pks, str):
            return [pks]
        return list(pks)

    if isinstance(chunk, pl.DataFrame):
        df = chunk
    elif isinstance(chunk, list):
        df = pl.DataFrame(chunk)
    elif isinstance(chunk, dict):
        df = pl.DataFrame([chunk])
    else:
        return pl.DataFrame(), pl.DataFrame()

    if df.is_empty():
        return pl.DataFrame(), pl.DataFrame()

    df = flatten_df(df, ctx.flatten)
    identity = _normalize_pks(ctx.primary_keys)
    quarantine_batches: list[pl.DataFrame] = []

    operations = (
        ("schema", lambda d: apply_schema_contract(d, ctx)),
        ("null_pks", lambda d: detect_null_pks(d, identity)),
        ("business_rules", lambda d: evaluate(d, ctx.business_rules)),
    )
    for _name, operation in operations:
        df, q = quarantine_apply(df, operation, identity_columns=identity)
        if not q.is_empty():
            quarantine_batches.append(q)

    combined = (
        pl.concat(quarantine_batches, how="diagonal") if quarantine_batches else pl.DataFrame()
    )
    return df, combined


def _decode_json_df(raw: Any) -> pl.DataFrame:
    if isinstance(raw, str) and raw:
        return pl.read_json(raw.encode("utf-8"))
    return pl.DataFrame()


def consume_ray_batches(
    ray_dataset: ray.data.Dataset,
    context: ExtractContext,
) -> Generator[tuple[pl.DataFrame, pl.DataFrame], None, None]:
    global_limit = (
        context.sql_context.main.limit if context.sql_context and context.sql_context.main else None
    )

    def _from_ray_data():
        for batch in ray_dataset.iter_batches(batch_format="default", batch_size=1):
            clean_raw = batch.get("clean", [None])[0]
            q_raw = batch.get("quarantine", [None])[0]

            yield _decode_json_df(clean_raw), _decode_json_df(q_raw)

    yield from enforce_limit_and_yield(_from_ray_data(), global_limit)


class DataExtractor(Extractor[T_Source]):
    """Generic Ray-based extractor with two execution patterns.

    **Pattern 1 — Divide-and-conquer** (DB, File):

        N pre-partitioned work units, each processed independently by a Ray
        task via Ray Data `map`. Fault tolerance comes free (Ray auto-retries
        failed tasks). Streaming via `iter_batches`. This is the default
        implementation of `_ray_generator()`.

    **Pattern 2 — Producer-consumer** (API, cursor pagination):

        A single producer paginates serially (network I/O) and pushes raw
        payloads to a bounded queue. N consumers parse + process in parallel.
        Plain `ray.remote(...)` tasks, not Ray Data: the pattern involves
        cross-task coordination via a shared queue, which Ray Data's
        per-batch transform model doesn't express.

    Both patterns share:
      - `extract()` — the public Generator entrypoint
      - `_get_work_units()` — declares the parallel structure
      - `_enforce_limit_and_yield()` — global limit slicing

    Subclasses that fit divide-and-conquer should only implement
    `_get_work_units()`. Subclasses that need producer-consumer should
    override `_ray_generator()` and call `_enforce_limit_and_yield()` on
    their result stream.
    """

    def __init__(self) -> None:
        self.source_files: list[str] = []

    def extract(
        self, source: T_Source, context: ExtractContext
    ) -> Generator[tuple[pl.DataFrame, pl.DataFrame], None, None]:
        yield from self._ray_generator(source, context)

    def _ray_generator(
        self, source: T_Source, context: ExtractContext
    ) -> Generator[tuple[pl.DataFrame, pl.DataFrame], None, None]:
        """Default: divide-and-conquer. Override for producer-consumer."""
        work_units = self._get_work_units(source, context)
        if not work_units:
            raise ValueError(f"No work units for resource {context.resource!r}")

        self._capture_source_files(work_units)
        LOG.info("Slicing into %d units from %s", len(work_units), context.resource)

        context_ref = ray.put(context)
        ds = ray.data.from_items([{"unit": u} for u in work_units])

        def worker_task(
            batch: dict[str, Any],
            ctx_ref: ray.ObjectRef,
        ) -> Generator[dict[str, list[str | None]], None, None]:
            from ingestion.extras.quarantine.gate import combine, tag_rejects
            from ingestion.services.connectors.factory import ServiceFactory
            from ingestion.services.health.service.breakers import (
                configure_service_breakers,
            )
            from loguru import logger as worker_log

            ctx: ExtractContext = ray.get(ctx_ref)
            units = batch["unit"]
            if ctx.workspace:
                configure_service_breakers(**ctx.monitor_params)

            svc = ServiceFactory.get_source(**ctx.src_connection)

            for unit in units:
                worker_log.info("Worker processing unit: %s", unit)
                chunk_count = 0

                for source_df, source_q in svc.pull(unit, sql_context=ctx.sql_context):
                    clean_df, chunk_q = process_chunk(source_df, ctx)
                    quarantine_df = combine(
                        tag_rejects(source_q, reason="SOURCE_REJECT"),
                        chunk_q,
                    )
                    if clean_df.is_empty() and quarantine_df.is_empty():
                        continue

                    chunk_count += 1
                    yield {
                        "clean": [clean_df.write_json() if not clean_df.is_empty() else None],
                        "quarantine": [
                            (quarantine_df.write_json() if not quarantine_df.is_empty() else None)
                        ],
                    }

                worker_log.info("Worker done: %d chunk(s) from %s", chunk_count, unit)

        ray_dataset = ds.map_batches(
            worker_task,  # type: ignore[arg-type]
            batch_size=1,
            fn_kwargs={"ctx_ref": context_ref},
        )
        yield from consume_ray_batches(ray_dataset, context)

    def _capture_source_files(self, work_units: Sequence) -> None:
        if work_units and isinstance(work_units[0], dict) and "files" in work_units[0]:
            for unit in work_units:
                self.source_files.extend(unit.get("files", []))

    @abstractmethod
    def _get_work_units(self, source: T_Source, context: ExtractContext) -> Sequence[Any]: ...
