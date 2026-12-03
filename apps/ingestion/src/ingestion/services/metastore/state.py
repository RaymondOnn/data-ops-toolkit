from collections.abc import Generator

import polars as pl

from .base import Metastore


class NextTaskRecords(Metastore):
    TABLE = "META.DAEMON_TASK_POLL"

    def fetch_daemon_task_records(self) -> Generator[pl.DataFrame, None, None]:
        """Yields DataFrame batches for active daemon task polling."""
        sql = self.db.connector.select(table=self.TABLE)
        yield from self.db.fetch_df(sql)
