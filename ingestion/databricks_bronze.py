"""Bronze writer for Databricks (FLYWHEEL_ENGINE=databricks). Same contract as ingestion/bronze.py.

The connectors still run on the laptop (like Fivetran or Airbyte would run outside the
lakehouse). Each batch is:
1. written to a local Parquet file and uploaded to the landing Volume
   /Volumes/flywheel/raw/landing/_uploads/<table>/<window>_<id>.parquet  (kept as raw history);
2. loaded into the Unity Catalog Delta table flywheel.bronze.<table> with SQL on the warehouse:
   - first load:   CREATE TABLE ... CLUSTER BY (<date>) AS SELECT ... FROM read_files(...)
   - date window:  INSERT INTO ... REPLACE WHERE <date> BETWEEN start AND end SELECT ...
   - snapshot:     CREATE OR REPLACE TABLE ... AS SELECT ...

`REPLACE WHERE` is Delta's atomic "delete this window, insert these rows", the same
idempotency as delta-rs' predicate overwrite locally: re-loading a day never duplicates it.
"""

from __future__ import annotations

import tempfile
import uuid
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from dbx import client, config


def _upload(name: str, data: pa.Table, label: str) -> str:
    target = config.volume_path("_uploads", name, f"{label}_{uuid.uuid4().hex[:8]}.parquet")
    with tempfile.TemporaryDirectory() as tmp:
        local = Path(tmp) / "batch.parquet"
        pq.write_table(data, local)
        client.upload(str(local), target)
    return target


def _select(data: pa.Table, path: str) -> str:
    cols = ", ".join(f"`{c}`" for c in data.column_names)
    return f"SELECT {cols} FROM read_files('{path}', format => 'parquet')"


def _exists(full_name: str) -> bool:
    return bool(client.workspace().tables.exists(full_name).table_exists)


def replace_date_range(name: str, data: pa.Table, date_column: str, start: date, end: date) -> None:
    full = config.table("bronze", name)
    window = f"`{date_column}` BETWEEN DATE'{start.isoformat()}' AND DATE'{end.isoformat()}'"
    if data.num_rows == 0:
        if _exists(full):
            client.sql(f"DELETE FROM {full} WHERE {window}")
        return
    path = _upload(name, data, f"{start.isoformat()}_{end.isoformat()}")
    if not _exists(full):
        client.sql(f"CREATE TABLE {full} CLUSTER BY (`{date_column}`) AS {_select(data, path)}")
    else:
        client.sql(f"INSERT INTO {full} REPLACE WHERE {window} {_select(data, path)}")


def replace_snapshot(name: str, data: pa.Table) -> None:
    full = config.table("bronze", name)
    path = _upload(name, data, "snapshot")
    client.sql(f"CREATE OR REPLACE TABLE {full} AS {_select(data, path)}")
