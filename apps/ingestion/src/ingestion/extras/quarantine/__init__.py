"""Quarantine subsystem for ingestion.

Public surface:

  * QuarantineGate    — parses a source, evaluates rules, splits rows.
  * QuarantineLedger  — DB-backed record of ingestion batches.
  * AlertHook         — callback that receives quarantine summaries.
"""

from .alerts import AlertHandler, build_alert_payload, log_alert
from .gate import QuarantineGate
from .ledger import QuarantineLedger

__all__ = [
    "AlertHandler",
    "QuarantineGate",
    "QuarantineLedger",
    "build_alert_payload",
    "log_alert",
]
