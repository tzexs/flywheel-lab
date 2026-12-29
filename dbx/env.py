"""Print the non-secret connection settings dbt-databricks needs, as shell exports.

    eval "$(uv run python -m dbx.env)"   # used by `make dbx-dbt`

Only the workspace host and the warehouse's HTTP path: both are addresses, not secrets.
"""

from __future__ import annotations

from dbx import client


def main() -> None:
    host = client.workspace().config.host
    print(f"export DATABRICKS_HOST={host}")
    print(f"export DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/{client.warehouse_id()}")


if __name__ == "__main__":
    main()
