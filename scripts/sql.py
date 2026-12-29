"""Run one read-only SQL query against the dbt warehouse and print the result.

    make sql Q="select count(*) from marts.fct_bookings"
    make sql Q="select count(*) from bronze.product_bookings"

Runs the same setup as `make warehouse-ui` (scripts/warehouse_ui_init.sql): an
in-memory session that attaches data/warehouse.duckdb read-only, in UTC, plus a
`bronze` database of views over the Delta tables. Used by the exercises in docs/LAB.md.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[1]
INIT_SQL = REPO_ROOT / "scripts" / "warehouse_ui_init.sql"
WAREHOUSE = Path(os.environ.get("FLYWHEEL_DATA_DIR", REPO_ROOT / "data")) / "warehouse.duckdb"


def main() -> None:
    if len(sys.argv) != 2 or not sys.argv[1].strip():
        raise SystemExit('Usage: make sql Q="select ..."')
    if not WAREHOUSE.exists():
        raise SystemExit(f"{WAREHOUSE} not found: run `make dbt` first.")
    os.chdir(REPO_ROOT)  # the init script uses paths relative to the repo root
    with duckdb.connect() as con:
        con.execute(INIT_SQL.read_text())
        con.sql(sys.argv[1]).show(max_rows=40, max_width=200)


if __name__ == "__main__":
    main()
