# ingestion/core/stages/extract/execution/api.py

import contextlib
from collections.abc import Generator, Sequence
from typing import Any, cast

import polars as pl
import ray
from ingestion.core.activities.extract.execution.base import ExtractContext, Extractor
from ingestion.core.activities.extract.execution.streaming import (
    QueueError,
    enforce_limit_and_yield,
    iter_queue_results,
)
from ingestion.services.api import APISource
from loguru import logger
from ray.util.queue import Queue

from .data import DataExtractor, process_chunk

LOG = logger

_CONSUMER_TIMEOUT_SECS = 300.0


# ----------------------------------------------------------------------------
# Producer / Consumer tasks
# ----------------------------------------------------------------------------
# NOTE: these run in Ray worker processes. Keep imports they need inside the
# function body so they are re-imported on each worker (Ray pickles the
# function, not the module state).


def _api_producer_task(
    unit: dict[str, Any],  # 1
    ctx_ref: ray.ObjectRef,  # 2
    page_queue: Queue,  # 3
    num_consumers: int,  # 4
) -> None:
    """Stream raw payloads; always signal termination to every consumer."""
    from ingestion.services.connectors.factory import ServiceFactory

    ctx: ExtractContext = ray.get(ctx_ref)
    source = cast("APISource", ServiceFactory.get_source(**ctx.src_connection))
    endpoint = unit.get("endpoint_name", ctx.resource)
    LOG.info("API producer started: %s", endpoint)

    page_count = 0
    try:
        for payload in source.get_payloads(unit):
            page_queue.put(payload)
            page_count += 1
    except BaseException as exc:
        LOG.exception("API producer failed after %d pages", page_count)
        for _ in range(num_consumers):
            page_queue.put(QueueError(exc))
        return
    finally:
        try:
            for _ in range(num_consumers):
                page_queue.put(None)
        except Exception:
            LOG.warning("Could not push termination sentinels; queue likely GC'd")
        LOG.info("API producer finished: %d page(s)", page_count)


def _api_consumer_task(
    ctx_ref: ray.ObjectRef,  # 1
    page_queue: Queue,  # 2
    result_queue: Queue,  # 3
    parser_cfg_ref: ray.ObjectRef,  # 4
) -> None:
    """Parse raw payloads on this worker; push results downstream."""
    ctx: ExtractContext = ray.get(ctx_ref)
    parser = _build_parser(ray.get(parser_cfg_ref))
    LOG.info("API consumer ready (parser=%s)", type(parser).__name__)

    processed = 0
    try:
        while True:
            item = page_queue.get()
            if item is None:
                return
            if isinstance(item, QueueError):
                result_queue.put(item)
                return

            try:
                df = parser(item)
            except Exception as exc:
                LOG.exception("Parser failed on payload of type %s", type(item).__name__)
                result_queue.put(QueueError(exc))
                return

            if df.is_empty():
                continue

            clean_df, q_df = process_chunk(df, ctx)
            if clean_df.is_empty() and q_df.is_empty():
                continue

            result_queue.put((clean_df, q_df))
            processed += 1
    finally:
        result_queue.put(None)
        LOG.info("API consumer exited after %d result(s)", processed)


def _build_parser(parser_cfg: Any) -> Any:
    from api.parse import JSONParser, Parser, ParserType
    from utils.packages import import_callable

    if parser_cfg is None:
        return JSONParser()
    if parser_cfg.type == ParserType.CUSTOM_PYTHON:
        if not parser_cfg.class_path:
            raise ValueError("Custom parser requires 'class_path'.")
        return import_callable(parser_cfg.class_path)(**parser_cfg.kwargs)
    return Parser.create(parser_cfg.type.value, **parser_cfg.kwargs)


# ----------------------------------------------------------------------------
# Extractor
# ----------------------------------------------------------------------------


@Extractor.register("api")
class APIExtractor(DataExtractor[APISource]):
    """Producer-consumer streaming for REST APIs.

    Producer: single-threaded pagination (network I/O), pushes raw payloads.
    Consumers: N workers parse payloads and run `process_chunk` (CPU).
    Driver: drains results, enforces global limit, cancels all tasks on exit.

    Plain `ray.remote(...)` tasks, not Ray Data — the pattern requires a
    shared bounded queue for backpressure, which Ray Data's per-block
    transform model cannot express. DB and File extractors use the
    divide-and-conquer path via `DataExtractor._ray_generator`.
    """

    def _get_work_units(
        self, source: APISource, context: ExtractContext
    ) -> Sequence[dict[str, Any]]:
        if not context.resource:
            raise ValueError("Resource/Endpoint required for API extractor")
        return source.parallelize(
            target=context.resource,
            sql_context=getattr(context, "sql_context", None),
            num_workers=context.num_workers,
            runtime_vars=getattr(context, "runtime_vars", {}),
            partition_date=getattr(context, "partition_date", None),
        )

    def _ray_generator(
        self, source: APISource, context: ExtractContext
    ) -> Generator[tuple[pl.DataFrame, pl.DataFrame], None, None]:
        """Producer-consumer override of the base divide-and-conquer generator.

        Why override: cursor pagination is serial by nature — no N-unit
        partitioning is possible for token/OData cursors.
        """
        work_units = self._get_work_units(source, context)
        if not work_units:
            raise ValueError(f"No work units for resource {context.resource!r}")
        unit = work_units[0]
        num_workers = max(1, context.num_workers or 1)

        page_queue: Queue = Queue(maxsize=num_workers * 2)
        result_queue: Queue = Queue(maxsize=num_workers * 2)
        ctx_ref = ray.put(context)

        spec = source.connector._spec(unit["endpoint_name"])
        parser_cfg_ref = ray.put(spec.parser)

        # Producer — 4 args to _api_producer_task(unit, ctx_ref, page_queue, num_consumers)
        producer_ref = ray.remote(_api_producer_task).remote(
            unit,
            ctx_ref,
            page_queue,
            num_workers,
        )

        # Consumers — 4 args to _api_consumer_task(ctx_ref, page_queue, result_queue, parser_cfg_ref)
        consumer_refs = [
            ray.remote(_api_consumer_task).remote(
                ctx_ref,
                page_queue,
                result_queue,
                parser_cfg_ref,
            )
            for _ in range(num_workers)
        ]

        global_limit = (
            context.sql_context.main.limit
            if context.sql_context and context.sql_context.main
            else None
        )

        try:
            results = iter_queue_results(
                result_queue,
                num_workers,
                timeout_secs=_CONSUMER_TIMEOUT_SECS,
            )
            yield from enforce_limit_and_yield(results, global_limit)
        finally:
            for ref in [producer_ref, *consumer_refs]:
                with contextlib.suppress(Exception):
                    ray.cancel(ref, force=True)
