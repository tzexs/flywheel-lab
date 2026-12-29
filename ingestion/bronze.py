"""Write Arrow tables to Delta bronze tables (delta-rs, no JVM).

Every bronze table gets three metadata columns:
- `_loaded_at`  when this batch was written (UTC)
- `_source`     where the rows came from (API endpoint or landing folder)
- `_batch_id`   one id per ingestion run, to trace rows back to a run

Loads are idempotent: a date-incremental load *replaces* the date range it
covers (Delta `replaceWhere`-style overwrite with a predicate), so re-running a
day never duplicates rows.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from dbx.config import on_databricks
from ingestion.paths import bronze_dir

METADATA_FIELDS = [
    pa.field("_loaded_at", pa.timestamp("us", tz="UTC")),
    pa.field("_source", pa.string()),
    pa.field("_batch_id", pa.string()),
]


def table_path(name: str) -> Path:
    return bronze_dir() / name


def add_metadata(data: pa.Table, source: str, batch_id: str) -> pa.Table:
    n = data.num_rows
    loaded_at = pa.array([datetime.now(UTC)] * n, type=pa.timestamp("us", tz="UTC"))
    return (
        data.append_column(METADATA_FIELDS[0], loaded_at)
        .append_column(METADATA_FIELDS[1], pa.array([source] * n, type=pa.string()))
        .append_column(METADATA_FIELDS[2], pa.array([batch_id] * n, type=pa.string()))
    )


def replace_date_range(name: str, data: pa.Table, date_column: str, start: date, end: date) -> None:
    """Replace rows with `start <= date_column <= end` by `data` (partitioned by date_column)."""
    if on_databricks():  # phase 8: same contract, Unity Catalog table instead of a local folder
        from ingestion import databricks_bronze

        return databricks_bronze.replace_date_range(name, data, date_column, start, end)
    path = table_path(name)
    predicate = f"{date_column} >= '{start.isoformat()}' AND {date_column} <= '{end.isoformat()}'"
    if not DeltaTable.is_deltatable(str(path)):
        path.mkdir(parents=True, exist_ok=True)
        write_deltalake(str(path), data, mode="overwrite", partition_by=[date_column])
    elif data.num_rows == 0:
        DeltaTable(str(path)).delete(predicate)
    else:
        write_deltalake(
            str(path), data, mode="overwrite", predicate=predicate, partition_by=[date_column]
        )


def replace_snapshot(name: str, data: pa.Table) -> None:
    """Full refresh for small dimension snapshots (campaigns, activities)."""
    if on_databricks():
        from ingestion import databricks_bronze

        return databricks_bronze.replace_snapshot(name, data)
    path = table_path(name)
    path.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(path), data, mode="overwrite", schema_mode="overwrite")
