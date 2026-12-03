"""DB-backed ingestion batch ledger."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from uuid import uuid4

import polars as pl

# TODO: Shift to metadata repo

DEFAULT_LEDGER_TABLE = "ingestion_audit_ledger"
LEDGER_COLUMNS: tuple[str, ...] = (
    "batch_id",
    "parent_batch_id",
    "source_file",
    "run_type",
    "status",
    "started_at",
    "rows_clean",
    "rows_quarantined",
)
"""Canonical ledger table schema. Order matters — it defines the column order
of the DataFrame written by QuarantineLedger.start."""


class RunType(StrEnum):
    """Values for QuarantineLedger.run_type."""

    INITIAL = "INITIAL"
    REPLAY = "REPLAY"


class BatchStatus(StrEnum):
    """Values for QuarantineLedger.status."""

    STARTED = "STARTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class QuarantineLedger:
    """DB-backed record of ingestion batches.

    A row is written at start with status=STARTED. A later update sets
    status=COMPLETED or status=FAILED. A row stuck in STARTED after a
    process restart is the replay signal.
    """

    def __init__(self, connection_uri: str, table_name: str = DEFAULT_LEDGER_TABLE):
        self.connection_uri = connection_uri
        self.table_name = table_name

    def start(
        self,
        source: str,
        is_replay: bool = False,
        parent_batch_id: str | None = None,
    ) -> str:
        """Register a new ingestion attempt. Returns the batch ID."""
        batch_id = uuid4().hex
        row = pl.DataFrame(
            {
                "batch_id": [batch_id],
                "parent_batch_id": [parent_batch_id],
                "source_file": [source],
                "run_type": [RunType.REPLAY.value if is_replay else RunType.INITIAL.value],
                "status": [BatchStatus.STARTED.value],
                "started_at": [datetime.now().isoformat()],
                "rows_clean": [0],
                "rows_quarantined": [0],
            }
        )
        # Fail fast if the literal dict drifts from the canonical schema.
        assert (
            tuple(row.columns) == LEDGER_COLUMNS
        ), f"LEDGER_COLUMNS drift: expected {LEDGER_COLUMNS}, got {tuple(row.columns)}"
        row.write_database(
            table_name=self.table_name,
            connection=self.connection_uri,
            if_table_exists="append",
        )
        return batch_id

    def complete(self, batch_id: str, rows_clean: int, rows_quarantined: int) -> None:
        """Mark a batch COMPLETED.

        NOTE: polars has no UPDATE primitive. Wire this to the project DB
        connector before relying on the ledger for replay detection.
        """
        raise NotImplementedError(
            f"QuarantineLedger.complete not wired "
            f"(batch_id={batch_id}, clean={rows_clean}, quarantined={rows_quarantined})"
        )
