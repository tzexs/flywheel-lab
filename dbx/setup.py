"""Create everything Flywheel Lab needs in a Databricks workspace. Safe to re-run.

    uv run python -m dbx.setup          # or: make dbx-setup

1. A serverless SQL warehouse `flywheel-serverless` (2X-Small, 1 cluster, stops after 10 min).
2. The Unity Catalog catalog `flywheel` and the schemas raw, bronze, semantic, experiments.
3. The managed Volume /Volumes/flywheel/raw/landing (the cloud "landing zone").

dbt creates its own schemas (staging, intermediate, marts, reference) on the first build.
"""

from __future__ import annotations

from databricks.sdk.service.sql import CreateWarehouseRequestWarehouseType

from dbx import client, config


def ensure_warehouse() -> str:
    w = client.workspace()
    for wh in w.warehouses.list():
        if wh.name == config.WAREHOUSE_NAME:
            print(f"  warehouse {wh.name} exists (id {wh.id}, state {wh.state})")
            return wh.id
    print(f"  creating serverless warehouse {config.WAREHOUSE_NAME} (2X-Small, auto-stop 10 min)")
    wh = w.warehouses.create(
        name=config.WAREHOUSE_NAME,
        cluster_size="2X-Small",
        min_num_clusters=1,
        max_num_clusters=1,
        auto_stop_mins=10,
        enable_serverless_compute=True,
        warehouse_type=CreateWarehouseRequestWarehouseType.PRO,
    ).result()
    print(f"  warehouse ready (id {wh.id})")
    return wh.id


def main() -> None:
    me = client.workspace().current_user.me()
    print(f"Workspace user: {me.user_name}")
    print("1/3 SQL warehouse")
    client.warehouse_id.cache_clear()
    ensure_warehouse()

    print(f"2/3 catalog {config.CATALOG} and schemas")
    client.sql(
        f"CREATE CATALOG IF NOT EXISTS {config.CATALOG} "
        "COMMENT 'Flywheel Lab: synthetic travel-marketplace data (portfolio project)'"
    )
    for schema, comment in config.SCHEMAS.items():
        client.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{schema} COMMENT '{comment}'")
        print(f"  {config.CATALOG}.{schema}")

    print("3/3 landing volume")
    client.sql(
        f"CREATE VOLUME IF NOT EXISTS {config.CATALOG}.raw.{config.VOLUME} "
        "COMMENT 'Daily Parquet files uploaded by ingestion/ before the bronze load'"
    )
    print(f"  {config.volume_path()}")
    print("Done. Next: make dbx-ingest")


if __name__ == "__main__":
    main()
