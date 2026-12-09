"""Publish activity for promoting staged data to production."""

from typing import TYPE_CHECKING, Any

from loguru import logger
from utils.dates import current_timestamp

from ingestion.core.activities.contracts.activity import Activity, ActivityResult
from ingestion.core.activities.models import WriteMode
from ingestion.core.activities.types import ActivityType
from ingestion.services.connectors.factory import ServiceFactory
from ingestion.utils.exceptions import RollbackRequired

from .config import PublishConfig
from .types import PUBLISH_POLICIES, PublishPayload, PublishPolicy

if TYPE_CHECKING:
    from ingestion.core.activities.types import ActivityContext, ActivityPayload
    from ingestion.core.models.task import TaskManifest, TaskWorkspace
    from ingestion.services.health.system import SystemMonitor


LOG = logger


@Activity.register(key=ActivityType.PUBLISH.value)
class PublishActivity(Activity[PublishConfig]):
    """Activity for promoting staged data to production.

    This activity handles the "Promotion" phase of the load strategy, moving data
    from a temporary staging area (created in the WRITE activity) to the final
    production destination.
    """

    requires_disk_space: bool = False
    config_class = PublishConfig
    payload: "ActivityPayload"

    def pre_flight(
        self,
        system: "SystemMonitor",
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        manifest: "TaskManifest",
    ) -> None:
        """Start sink and verify staging artifact exists.

        Args:
            task (Task): The current task instance being executed.

        Raises:
            RollbackRequired: If the WRITE Activity manifest or the staging
                artifact identifier is missing.

        Notes:
            We explicitly check for the `staging_artifact` here to prevent
            the loader from attempting a promotion on a non-existent or
            corrupted staging state. If missing, we rewind to WRITE to
            re-attempt the staging process.
        """
        super().pre_flight(system, ctx, workspace, manifest)

        # Resolve Placeholders in config
        self.source = self.render_placeholders(
            target=self.config.staging_artifact_ref,
            manifest=manifest,
            step_id=self.step_id,
        )
        if self.source is None:
            raise RollbackRequired(ActivityType.WRITE.value, "Staging artifact not found")

        self.sink = ServiceFactory.get_sink(**self.config.connection)

    def _execute(
        self,
        ctx: "ActivityContext",
        workspace: "TaskWorkspace",
        manifest: "TaskManifest",
    ) -> ActivityResult:
        """Promote staged data to production.

        Args:
            task (Task): The task instance containing the manifest and context.

        Returns:
            str: The name of the next activity (usually ARCHIVE) or 'FINISH'.

        Raises:
            RollbackRequired: If the write manifest is unexpectedly None.
            Exception: Propagates any underlying database or promotion errors.

        Notes:
            - We use the `loader.promote` method to verify that the data swap
              is handled according to the specific sink's best practices
              (e.g., partition exchange, atomic renames, or transactional deletes).
        """
        start_ts = current_timestamp(naive=True).isoformat(sep=" ")

        if manifest.is_empty_result_set:
            LOG.info(
                f"Step '{self.step_id}': The manifest shows an empty result set. "
                "The activity does not publish data."
            )
            return ActivityResult(
                payload=PublishPayload(
                    step_id=self.step_id,
                    final_path=self.config.target,
                    rows_processed=0,
                    start_time=start_ts,
                ),
            )

        # 2. Extract partition metrics from WRITE activity outcome
        partitions: list[dict[str, Any]] = self.render_placeholders(
            "{{upstream.partitions}}", manifest=manifest, step_id=self.step_id
        )
        LOG.info(f"Promoting {self.source} to {self.config.target}")

        # Finalize sink operations
        policy = self.get_publish_policy(self.config)
        total_promoted_rows = 0

        if partitions:
            LOG.info(
                f"Publishing {len(partitions)} partition(s) from '{self.source}' to '{self.config.target}'"
            )

            for part_metric in partitions:
                p_val = part_metric["partition_date"]
                p_expected_count = part_metric["rows_processed"]

                LOG.info(
                    f"Promoting partition '{p_val}' ({p_expected_count:_} rows) to {self.config.target}..."
                )

                self.sink.promote(
                    source=self.source,
                    destination=self.config.target,
                    expected_count=p_expected_count,
                    update_key=self.config.update_key,
                    partition_value=p_val,
                    primary_keys=self.config.primary_keys,
                    merge_ops=policy.merge_ops,
                    soft_delete_missing=self.config.soft_delete_missing,
                    soft_delete_column=self.config.soft_delete_column,
                )
                total_promoted_rows += p_expected_count
                LOG.success(f"Successfully promoted partition: '{p_val}'")

        LOG.success(
            f"Publish complete: {self.config.target} ({total_promoted_rows:_} total rows promoted)."
        )
        return ActivityResult(
            payload=PublishPayload(
                step_id=self.step_id,
                final_path=self.config.target,
                rows_processed=total_promoted_rows,
                start_time=start_ts,
            ),
            data_folder=None,
        )

    @staticmethod
    def get_publish_policy(config: PublishConfig) -> PublishPolicy:
        mode = config.mode
        delta_merge_type = config.delta_merge_type

        # Guarantee delta_merge_type is only evaluated for DELTA mode
        merge_type = delta_merge_type if mode == WriteMode.DELTA else None

        policy = PUBLISH_POLICIES.get((mode, merge_type))
        if not policy:
            raise NotImplementedError(
                f"No policy defined for WriteMode '{mode}' with DeltaMergeType '{merge_type}'"
            )

        # 1. Enforce strict preconditions early
        if policy.requires_pks and not config.primary_keys:
            raise ValueError(f"WriteMode '{mode.value}' requires primary_keys to be defined.")

        if policy.requires_update_key and not config.update_key:
            raise ValueError(f"WriteMode '{mode.value}' requires update_key to be defined.")
        return policy
