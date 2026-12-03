import time
from typing import Any

import msgspec
from loguru import logger
from storage.cache import Cache
from utils.dates import current_timestamp

from ingestion.core.models.task.types import ExecutionStatus
from ingestion.core.orchestrator.common.state import StateHub
from ingestion.core.orchestrator.common.task.types import TaskMetadata

LOG = logger


class TaskCache:
    """Manages the atomic lifecycles of active cache entries and external persistent state."""

    def __init__(self, cache_config, prefix: str, state_hub: StateHub | None = None):
        self.prefix = f"{prefix.rstrip(':')}:" if prefix else prefix
        self.client = Cache.create(
            key=cache_config["key"],
            directory=str(cache_config["directory"]),
            namespace=prefix,
            size_limit=cache_config.get("size_limit", 2**30),
            timeout=cache_config.get("timeout", 5),
        )
        self.state_hub = state_hub  # Your external DB / State Store instance
        LOG.trace(f"TRACE:TaskCache initialised. Cache Location: {self.client.directory}")
        LOG.debug(f"DEBUG:TaskCache initialised. Cache Location: {self.client.directory}")
        LOG.info(f"INFO:TaskCache initialised. Cache Location: {self.client.directory}")

    def _sanitize_key(self, key: str) -> str:
        """Ensure key has exactly one leading prefix segment."""
        prefix = self.prefix

        # Strip all leading duplicates of the prefix
        while key.startswith(prefix + prefix.rstrip(":")):
            key = key[len(prefix) :]

        # Ensure exactly one prefix
        if not key.startswith(prefix):
            key = f"{prefix}{key}"

        return key

    def get(self, key: str) -> TaskMetadata:
        """Retrieves and strongly types metadata from cache with an automatic database fallback."""
        cache_key = self._sanitize_key(key)

        client_key = cache_key
        client_key = client_key.removeprefix(self.prefix)

        try:
            raw = self.client.get(client_key)
            if raw:
                if isinstance(raw, TaskMetadata):
                    return raw

                # Otherwise, fall back to parsing raw bytes/strings
                return TaskMetadata.from_raw_cache(raw)
        except Exception:
            LOG.exception(
                f"Serialization crash decoding metadata inside worker for key {cache_key}"
            )
            raise

        # Fallback Strategy: If cache evaporated but worker is recovering, check State Store
        run_id = cache_key.rsplit(":", maxsplit=1)[
            -1
        ]  # Safely localized inside repository boundaries
        if self.state_hub:
            db_record = self.state_hub.store.get(run_id)
            if db_record:
                metadata = msgspec.convert(db_record, type=TaskMetadata)
                # Rehydrate active cache
                self.client.set(cache_key, metadata)
                return metadata

        raise ValueError(f"Failed to load task metadata for {cache_key}")

    def pop(self, key: str, default: Any) -> Any:
        cache_key = self._sanitize_key(key)
        client_key = cache_key
        client_key = client_key.removeprefix(self.prefix)

        return self.client.pop(client_key, default)

    def find(self, pattern: str):
        if not pattern.startswith(self.prefix):
            pattern = f"{self.prefix}{pattern}"

        return set(self.client.iterkeys(pattern=pattern))

    def transition_state(
        self,
        metadata: TaskMetadata,
        next_status: ExecutionStatus,
        next_step_id: str | None = None,
        **overrides,
    ) -> str:
        """Rotate the cache key, mutate metadata in place, sync to DB.

        Not safe for concurrent writers to the same task. Callers that hold
        FileLock must not re-enter (see TaskManager._dispatch_task). The DB
        sync is best-effort — a failure is logged, not raised, so the cache
        stays consistent with a possibly-stale DB row.
        """
        # 1. Purge old tracking footprint
        old_key = self._sanitize_key(metadata.generate_cache_key())
        old_client_key = old_key.removeprefix(self.prefix)
        self.client.pop(old_client_key, None)

        # 2. Apply metadata overrides
        metadata.status = next_status.value
        metadata.last_hb = time.time()
        if next_step_id:
            metadata.current_step_id = next_step_id
        for field, value in overrides.items():
            if hasattr(metadata, field):
                setattr(metadata, field, value)

        # 3. Save to active operational runtime cache
        new_key = self._sanitize_key(metadata.generate_cache_key())
        new_client_key = new_key.removeprefix(self.prefix)
        self.client.set(new_client_key, metadata)
        LOG.trace("Cache updated", old_key=old_key, new_key=new_key)

        # 4. Asynchronously or synchronously sync to the external persistent state store
        if self.state_hub:
            try:
                # Parse the metadata object cleanly to the ClickHouse schema format
                update_record = {
                    "JOB_ID": metadata.run_id,  # Maps to your logging identifiers
                    "DATASET_ID": metadata.dataset_id,
                    "PARTITION_DATE": metadata.partition_date,
                    "JOB_STATUS": metadata.status,
                    "CURRENT_STEP": metadata.current_step_id,
                    "REMARKS": overrides.get("remarks"),
                    "RETRY_ATTEMPTS": getattr(metadata, "retry_count", 0),
                    "LAST_UPDATED_AT_TS_LC": current_timestamp().isoformat(sep=" "),
                }
                self.state_hub.update_task(metadata.run_id, update_record)
            except Exception:
                LOG.exception(f"StateHub telemetry broadcast failed for {metadata.run_id}")
        return new_key
