"""Run SQL on a Databricks SQL warehouse and upload files to a Volume.

Uses the Statement Execution API (POST /api/2.0/sql/statements) through the Databricks SDK:
- parameters are bound with named markers (`:start`), never pasted into the SQL text;
- the call waits up to 50 s, then polls until the statement finishes;
- values come back as strings and are cast here using the result schema.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import date
from functools import cache

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import (
    ExecuteStatementRequestOnWaitTimeout,
    StatementParameterListItem,
    StatementState,
)

from dbx import config

TERMINAL = {
    StatementState.SUCCEEDED,
    StatementState.FAILED,
    StatementState.CANCELED,
    StatementState.CLOSED,
}


class DatabricksError(RuntimeError):
    """A statement that failed on the warehouse (the message is Databricks' own)."""


@cache
def workspace() -> WorkspaceClient:
    """Laptop: the CLI profile. With DATABRICKS_CLIENT_ID / _SECRET / _HOST set (a service
    principal, e.g. in CI or a scheduler): OAuth M2M from the environment."""
    import os

    if os.environ.get("DATABRICKS_CLIENT_ID"):
        return WorkspaceClient()
    return WorkspaceClient(profile=config.PROFILE)


@cache
def warehouse_id() -> str:
    import os

    if os.environ.get("DATABRICKS_WAREHOUSE_ID"):
        return os.environ["DATABRICKS_WAREHOUSE_ID"]
    for wh in workspace().warehouses.list():
        if wh.name == config.WAREHOUSE_NAME:
            return wh.id
    raise SystemExit(
        f"No SQL warehouse named {config.WAREHOUSE_NAME!r}. Run `make dbx-setup` first, "
        "or set DATABRICKS_WAREHOUSE_ID."
    )


@dataclass(frozen=True)
class Result:
    columns: list[str]
    rows: list[dict]


def _param(name: str, value) -> StatementParameterListItem:
    if value is None:
        return StatementParameterListItem(name=name)
    if isinstance(value, date):
        return StatementParameterListItem(name=name, value=value.isoformat(), type="DATE")
    if isinstance(value, bool):
        return StatementParameterListItem(name=name, value=str(value).lower(), type="BOOLEAN")
    if isinstance(value, int):
        return StatementParameterListItem(name=name, value=str(value), type="BIGINT")
    if isinstance(value, float):
        return StatementParameterListItem(name=name, value=repr(value), type="DOUBLE")
    return StatementParameterListItem(name=name, value=str(value), type="STRING")


def _cast(value: str | None, type_name: str):
    if value is None:
        return None
    t = type_name.upper()
    if t in ("INT", "LONG", "SHORT", "BYTE", "BIGINT", "SMALLINT", "TINYINT"):
        return int(value)
    if t in ("DOUBLE", "FLOAT", "DECIMAL"):
        return float(value)
    if t == "BOOLEAN":
        return value.lower() == "true"
    return value  # STRING, DATE (ISO text), TIMESTAMP (ISO text)


def sql(statement: str, params: dict | None = None, schema: str | None = None) -> Result:
    """Run one statement and return its rows (empty for DDL/DML)."""
    w = workspace()
    resp = w.statement_execution.execute_statement(
        statement=statement,
        warehouse_id=warehouse_id(),
        catalog=config.CATALOG,
        schema=schema,
        parameters=[_param(k, v) for k, v in (params or {}).items()],
        wait_timeout="50s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
    )
    while resp.status.state not in TERMINAL:
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        error = resp.status.error.message if resp.status.error else resp.status.state
        raise DatabricksError(f"{error}\n--- statement ---\n{statement}")

    if resp.manifest is None or resp.manifest.schema is None:
        return Result([], [])
    cols = resp.manifest.schema.columns or []
    names = [c.name for c in cols]
    types = [c.type_name.value if hasattr(c.type_name, "value") else str(c.type_name) for c in cols]
    data = list((resp.result.data_array if resp.result else None) or [])
    chunk = resp.result.next_chunk_index if resp.result else None
    while chunk is not None:  # large results come in chunks
        part = w.statement_execution.get_statement_result_chunk_n(resp.statement_id, chunk)
        data += part.data_array or []
        chunk = part.next_chunk_index
    rows = [{n: _cast(v, t) for n, v, t in zip(names, row, types, strict=True)} for row in data]
    return Result(names, rows)


def upload(local_path: str, volume_file: str) -> None:
    """Copy one local file to a Volume path (overwrites)."""
    with open(local_path, "rb") as fh:
        workspace().files.upload(volume_file, fh, overwrite=True)
