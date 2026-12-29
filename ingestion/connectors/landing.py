"""Loaders for product and CRM Parquet files dropped in the landing zone.

Same `Connector` interface as the API connectors. A missing daily file is an
error, not an empty day: the generator writes a file for every day (even an
empty one), so a missing file means "not landed yet" (P4) and loading must not
silently publish a partial day.
"""

from __future__ import annotations

from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.connectors.base import Connector, daterange
from ingestion.paths import landing_dir


class MissingLandingFile(FileNotFoundError):
    """A daily file the load expects has not landed yet."""


class LandingDailyFiles(Connector):
    """`landing/<source>/date=YYYY-MM-DD/part-0.parquet` -> bronze, partitioned by `event_date`."""

    date_column = "event_date"

    def __init__(self, source: str, bronze_name: str) -> None:
        self.source = source
        self.name = bronze_name
        self.source_label = f"landing/{source}"

    def file_for(self, day: date):
        return landing_dir() / self.source / f"date={day.isoformat()}" / "part-0.parquet"

    def extract(self, start_date: date, end_date: date, state: dict) -> pa.Table:
        tables = []
        for day in daterange(start_date, end_date):
            path = self.file_for(day)
            if not path.exists():
                raise MissingLandingFile(f"{path} has not landed yet")
            t = pq.read_table(path)
            tables.append(
                t.append_column("event_date", pa.array([day] * t.num_rows, type=pa.date32()))
            )
        return pa.concat_tables(tables)


class LandingSnapshot(Connector):
    """`landing/<source>/snapshot.parquet` -> bronze (full refresh)."""

    mode = "snapshot"

    def __init__(self, source: str, bronze_name: str) -> None:
        self.source = source
        self.name = bronze_name
        self.source_label = f"landing/{source}/snapshot.parquet"

    def extract(self, start_date: date, end_date: date, state: dict) -> pa.Table:
        return pq.read_table(landing_dir() / self.source / "snapshot.parquet")
