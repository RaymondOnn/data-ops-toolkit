from typing import Any

import msgspec
from msgspec import Struct

from .checkpoint import CheckpointStore
from .history import ExecutionHistory
from .quarantine import QuarantineStore
from .schema import SchemaEvolutionLog
from .state import NextTaskRecords


class MetastoreTables(Struct):
    checkpoints: CheckpointStore
    quarantine: QuarantineStore
    schema: SchemaEvolutionLog
    history: ExecutionHistory
    state: NextTaskRecords


_cache: dict[str, MetastoreTables] = {}  # per worker process


def get_metastore_tables(metadata_db_config: dict[str, Any]) -> MetastoreTables:
    key = msgspec.json.encode(metadata_db_config, order="deterministic").decode()
    if key not in _cache:
        kw = metadata_db_config
        _cache[key] = MetastoreTables(
            checkpoints=CheckpointStore(**kw),
            quarantine=QuarantineStore(**kw),
            schema=SchemaEvolutionLog(**kw),
            history=ExecutionHistory(**kw),
            state=NextTaskRecords(**kw),
        )
    return _cache[key]
