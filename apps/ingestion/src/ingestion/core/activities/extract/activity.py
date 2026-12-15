import hashlib
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
from loguru import logger
from utils.dates import current_timestamp

from ingestion.core.activities.contracts.activity import Activity, ActivityResult
from ingestion.core.activities.extract.incremental.checkpoint import (
    checkpoint_scope,
    load_checkpoint,
    parse_backfill,
)
from ingestion.core.activities.extract.incremental.classify import (
    checkpoint_type_for,
    scope_for,
)
from ingestion.core.activities.extract.incremental.predicate import build_where_clause
from ingestion.core.activities.models import WriteMode
from ingestion.core.activities.quarantine import (
    APP_DEFAULT_ALERT_HANDLERS,
    QuarantineContext,
    QuarantineGate,
    QuarantineResult,
)
from ingestion.core.activities.types import ActivityType
from ingestion.core.activities.utils import merge_schemas
from ingestion.extras.checkpoints import CheckpointCursor, encode_value
from ingestion.services.connectors.factory import ServiceFactory
from ingestion.services.metastore.checkpoint import CheckpointStoreReader
from ingestion.services.metastore.quarantine import QuarantineStoreWriter

from .config import ExtractConfig
from .execution import (
    DataExtractor,
    ExtractContext,
    Extractor,
)
from .types import ExtractPayload, FileInfo, PartitionExtracted

if TYPE_CHECKING:
    from collections.abc import Callable

    from ingestion.core.activities.types import ActivityContext, ActivityPayload
    from ingestion.core.models.task import TaskManifest, TaskWorkspace
    from ingestion.services.health.system import SystemMonitor

LOG = logger
PART_FILENAME = "part_{i:04d}.parquet"
QUARANTINE_SINK_TARGET = "META.QUARANTINE_{resource}"


@Activity.register(key=ActivityType.EXTRACT)
class ExtractActivity(Activity[ExtractConfig]):
    """Extract raw data partition-by-partition using a registered Extractor."""

    config_class = ExtractConfig
    payload: "ActivityPayload"
    type: ActivityType
    _alert_handlers = APP_DEFAULT_ALERT_HANDLERS

    def __init__(self, step):
        super().__init__(step)
        self._rules_factory: Callable[[], dict[str, pl.Expr]] = dict

    def pre_flight(
        self,
        system: "SystemMonitor",
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        manifest: "TaskManifest",
    ) -> None:
        super().pre_flight(system, ctx, workspace, manifest)
        try:
            self.source = ServiceFactory.get_source(**self.config.connection)
            LOG.info(
                f"PRE-FLIGHT: Service {self.config.connection['type']} initialized successfully"
            )
        except Exception:
            LOG.exception("PRE-FLIGHT: Failed to start source")
            raise

    def _execute(
        self,
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        manifest: "TaskManifest",
    ) -> ActivityResult:
        LOG.debug(f"EXECUTE: ExtractActivity starting for task {ctx.run_id}")
        start_ts = current_timestamp(naive=True)
        extractor: DataExtractor = Extractor.create(self.config.connection["type"])
        data_dir = workspace.reset_data_dir(self.step_id)
        metastore = workspace.exec_ctx.app.metastore()()

        # 1. Determine target date partitions to extract (e.g. catch-up days)
        cursor = self._init_cursor(reader=metastore.checkpoints, ctx=ctx)
        target_partitions = cursor.target_partitions()
        LOG.info(f"Target partitions to process: {target_partitions}")

        # ── 3. Partition loop ─────────────────────────────────────────────
        quarantine_results: list[QuarantineResult] = []
        partition_payloads: dict[str, PartitionExtracted] = {}
        total_rows = 0
        schemas = []
        for p_date in target_partitions:
            payload, q_result, rows, p_schemas = self._process_partition(
                p_date=p_date,
                ctx=ctx,
                workspace=workspace,
                extractor=extractor,
                cursor=cursor,
                data_dir=data_dir,
            )
            partition_payloads[p_date] = payload
            if q_result is not None:
                quarantine_results.append(q_result)
            total_rows += rows
            schemas.extend(p_schemas)

        return self._build_payload(
            step_id=self.step_id,
            data_dir=data_dir,
            start_ts=start_ts,
            total_rows=total_rows,
            schemas=schemas,
            partitions=partition_payloads,
            quarantine=self._load_quarantine(metastore.quarantine, data_dir, quarantine_results),
        )

    # def _resolve_target_partitions(self, partition_date, checkpoint: Checkpoint) -> list[str]:
    #     """Calculates the list of discrete date partitions to process."""
    #     end_date_str = partition_date

    #     # 1. Non-incremental modes always process a single target partition
    #     if self.config.mode != WriteMode.DELTA:
    #         return [end_date_str]

    #     # Incremental date catch-up
    #     start_date_str = checkpoint.start_value
    #     if not start_date_str:
    #         return [end_date_str]

    #     try:
    #         start_dt = datetime.strptime(start_date_str, "%Y-%m-%d")
    #         end_dt = datetime.strptime(end_date_str, "%Y-%m-%d")
    #         if start_dt >= end_dt:
    #             return [end_date_str]

    #         dates = []
    #         curr = start_dt + timedelta(days=1)
    #         while curr <= end_dt:
    #             dates.append(curr.strftime("%Y-%m-%d"))
    #             curr += timedelta(days=1)
    #         return dates or [end_date_str]
    #     except ValueError:
    #         # Fallback if start_value was a full timestamp or non-date string
    #         return [end_date_str]

    @staticmethod
    def export_clean_chunk_to_parquet(
        clean_df: pl.DataFrame,
        output_dir: Path,
        chunk_idx: int,
        part_filename_template: str = "part_{i:04d}.parquet",
        update_key: str | None = None,
    ) -> FileInfo:
        # ) -> tuple[FileInfo, str | None, str | None]:
        """Writes a clean DataFrame chunk to a compressed Parquet file and extracts metadata.

        Args:
            clean_df: Validated Polars DataFrame chunk to write.
            output_dir: Partition target directory.
            chunk_idx: Sequential chunk index for filename generation.
            part_filename_template: String template for filename formatting.
            update_key: Optional watermark column to track min/max boundary values.

        Returns:
            FileInfo: Metadata object (path, checksum, row_count, size_bytes)
        """
        # 1. Write snappy-compressed Parquet file
        output_dir.mkdir(parents=True, exist_ok=True)
        part_path = output_dir / part_filename_template.format(i=chunk_idx)
        clean_df.write_parquet(part_path, compression="snappy")

        # # 3. Extract Watermark Bounds
        # chunk_min = None
        # chunk_max = None
        # if update_key and update_key in clean_df.columns:
        #     min_val = clean_df[update_key].min()
        #     max_val = clean_df[update_key].max()
        #     chunk_min = str(min_val) if min_val is not None else None
        #     chunk_max = str(max_val) if max_val is not None else None

        chunk_rows = clean_df.height
        file_size = part_path.stat().st_size
        file_info = FileInfo(
            path=str(part_path),
            checksum=ExtractActivity._calculate_checksum(part_path),
            row_count=chunk_rows,
            size_bytes=file_size,
            # max_checkpoint=chunk_max,
        )

        LOG.info(f"Wrote {chunk_rows:_} clean rows ({file_size / 1024:.1f} KB) to {part_path.name}")
        return file_info  # , chunk_min, chunk_max

    @staticmethod
    def _calculate_checksum(path: Path) -> str:
        hasher = hashlib.md5()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(8192), b""):
                hasher.update(chunk)
        return hasher.hexdigest()

    def resolve_resource_identify(self, extractor: "Extractor") -> str:
        source_files = getattr(extractor, "source_files", [])
        return self.source.resolve_identity(
            target=self.config.resource, items=source_files, glob=self.config.glob
        )

    def _process_partition(
        self,
        *,
        p_date: str,
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        extractor: "DataExtractor",
        cursor: "CheckpointCursor",
        data_dir: Path,
    ) -> tuple[PartitionExtracted, QuarantineResult | None, int, list[dict]]:
        """Extract one partition: consume chunks, persist clean, finalize quarantine.

        Returns (partition_payload, quarantine_result_or_None, row_count, schemas).
        Raises QuarantineThresholdExceeded if a limit trips mid-partition.
        """
        LOG.info(f"▶ Processing partition_date: {p_date}")
        # partition_resource = self.resolve_resource_identify(extractor)
        partition_resource = f"{self.config.resource}::{p_date}"

        q_gate = QuarantineGate(
            context=QuarantineContext(
                job_id=ctx.job_id,
                run_id=ctx.run_id,
                dataset_id=self.config.resource,
                activity_type=self.type,
                source=partition_resource,
                data_dir=data_dir,
                partition_key=p_date,
                target_error_rate=workspace.exec_ctx.app.quarantine.target_error_rate,
                min_sample_size=workspace.exec_ctx.app.quarantine.min_sample_size,
                hard_count_limit=workspace.exec_ctx.app.quarantine.hard_count_limit,
                max_consecutive_rejects=workspace.exec_ctx.app.quarantine.max_consecutive_rejects,
            ),
            alert_handlers=self._alert_handlers,
        )

        transaction_start = cursor.window_end
        extract_ctx = self._build_extract_ctx(
            ctx=ctx,
            workspace=workspace,
            cursor=cursor,
            p_date=p_date,
        )

        # Partition-specific staging folder
        partition_dir = workspace.get_partition_dir(self.step_id, partition_date=p_date)
        partition_dir.mkdir(parents=True, exist_ok=True)

        file_infos: list[FileInfo] = []
        schemas: list[dict] = []
        p_rows = 0
        chunk_idx = 0

        for clean_chunk, quarantine_chunk in extractor.extract(self.source, extract_ctx):
            q_gate.append(quarantine_chunk)
            check = q_gate.check_limits(clean_rows_seen=p_rows + clean_chunk.height)
            if check.tripped:
                q_gate.finalize(clean_rows=p_rows)
                raise q_gate.trip_exception(check)

            if clean_chunk.is_empty():
                continue

            file_info = self.export_clean_chunk_to_parquet(
                clean_df=clean_chunk,
                output_dir=partition_dir,
                chunk_idx=chunk_idx,
                part_filename_template=PART_FILENAME,
                update_key=self.config.update_key,
            )
            chunk_idx += 1
            p_rows += clean_chunk.height
            cursor.advance(clean_chunk)
            schemas.append(dict(clean_chunk.schema))
            file_infos.append(file_info)

        # 3. Store PartitionExtracted metadata with actual boundary values
        # Checkpoint table will extract info from here
        payload = PartitionExtracted(
            partition_date=p_date,
            row_processed=p_rows,
            file_count=len(file_infos),
            source_files=getattr(extractor, "source_files", []),
            files=file_infos,
            checkpoint_type=cursor.checkpoint.type.value,
            checkpoint_start=encode_value(transaction_start) or "",
            checkpoint_end=encode_value(cursor.window_end) or "",
            write_mode=str(self.config.mode),
            resource=partition_resource,
            is_backfill=cursor.is_backfill,
        )
        LOG.success(f"✓ Completed partition {p_date}: {p_rows:_} rows, {len(file_infos)} files")

        q_result = q_gate.finalize(clean_rows=p_rows)
        return payload, q_result, p_rows, schemas

    def _init_cursor(
        self,
        *,
        reader: CheckpointStoreReader,
        ctx: "ActivityContext",
    ) -> "CheckpointCursor":
        """Load the checkpoint and determine target partitions."""
        checkpoint = load_checkpoint(
            reader, ctx.job_id, self.config.resource, mode=self.config.mode
        )
        resource_type = self.config.connection["type"]
        return CheckpointCursor.begin(
            checkpoint,
            partition_date=ctx.partition_date,
            update_key=self.config.update_key,
            expected_type=checkpoint_type_for(
                self.config.mode, resource_type, self.config.update_key
            ),
            run_id=ctx.run_id,
            glob_template=self.config.glob,
            backfill=parse_backfill(self.config.backfill),
        )

    def _build_extract_ctx(
        self,
        *,
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        cursor: "CheckpointCursor",
        p_date: str,
    ) -> ExtractContext:
        """Build the ExtractContext for one partition."""
        resource_type = self.config.connection["type"]

        with checkpoint_scope(cursor, partition_date=p_date):
            # Build incremental predicate ONLY for incremental load modes (e.g. DELTA, CDC)
            # Skip for FULL_REFRESH and SNAPSHOT loads
            where = (
                None
                if self.config.mode in (WriteMode.SNAPSHOT, WriteMode.FULL_REFRESH)
                else build_where_clause(
                    cursor.as_checkpoint(),
                    update_key=cursor.update_key,
                    scope=scope_for(resource_type),
                    partition_date=p_date,
                    glob_template=cursor.glob_template,
                )
            )

        return ExtractContext(
            resource=self.config.resource,
            src_connection=self.config.connection,
            num_workers=self.config.num_workers,
            run_id=ctx.run_id,
            partition_date=p_date,
            job_id=ctx.job_id,
            workspace=str(ctx.workspace_dir),
            monitor_params={"snapshot_dir": str(workspace.exec_ctx.workspace.health_path)},
            sql_context=self.config.sql_context,
            columns=self.config.columns,
            batch_size=self.config.batch_size,
            null_if=self.config.null_if,
            glob=self.config.glob,
            flatten=self.config.flatten,
            update_key=self.config.update_key,
            primary_keys=self.config.primary_keys,
            incremental_predicate=where,
            # business_rules=self.config.business_rules,
        )

    @staticmethod
    def _load_quarantine(
        writer: QuarantineStoreWriter,
        data_dir: Path,
        results: list[QuarantineResult],
    ) -> QuarantineResult | None:
        """Combine per-partition results and bulk-load parquets to the DB.

        Returns the combined result (with store_error attached if the load
        failed), or None if no partition produced rejects.
        """
        combined = QuarantineResult.combine(results)
        if combined is None:
            return None

        load_error = writer.load_quarantine_events(data_dir / "quarantine")
        if load_error:
            LOG.error(f"Quarantine DB load failed: {load_error}")
            return combined.with_store_error(load_error)
        return combined

    @staticmethod
    def _build_payload(
        step_id: str,
        data_dir: Path,
        start_ts,
        total_rows: int,
        schemas: list[dict],
        partitions: dict[str, PartitionExtracted],
        quarantine: QuarantineResult | None,
    ) -> ActivityResult:
        """Assemble the ActivityResult returned by _execute."""
        final_schema = merge_schemas(schemas) if schemas else {}

        LOG.info(f"EXTRACT COMPLETED: {len(partitions)} partitions, {total_rows:_} rows")
        return ActivityResult(
            payload=ExtractPayload(
                step_id=step_id,
                artifact_folder=str(data_dir),
                rows_processed=total_rows,
                output_schema={k: str(v) for k, v in final_schema.items()},
                start_time=start_ts.isoformat(sep=" "),
                partitions=partitions,
                quarantine=quarantine,
            ),
            data_folder=data_dir,
        )
