"""Where things live on Databricks. Every name can be overridden with an environment variable.

    FLYWHEEL_ENGINE             duckdb (default) | databricks
    DATABRICKS_CONFIG_PROFILE   CLI profile in ~/.databrickscfg (default: flywheel-ws)
    FLYWHEEL_CATALOG            Unity Catalog catalog (default: flywheel)
    DATABRICKS_WAREHOUSE_ID     SQL warehouse id; if unset, the warehouse named
                                FLYWHEEL_WAREHOUSE_NAME (default: flywheel-serverless) is used

Credentials are never read here: the Databricks SDK finds them through the CLI profile
(`databricks auth login --host <workspace-url> --profile flywheel-ws`).
"""

from __future__ import annotations

import os

PROFILE = os.environ.get("DATABRICKS_CONFIG_PROFILE", "flywheel-ws")
CATALOG = os.environ.get("FLYWHEEL_CATALOG", "flywheel")
WAREHOUSE_NAME = os.environ.get("FLYWHEEL_WAREHOUSE_NAME", "flywheel-serverless")

# Schemas created by `make dbx-setup`. dbt creates staging/intermediate/marts/reference itself.
SCHEMAS = {
    "raw": "Files as they arrive: the landing Volume (Parquet uploads).",
    "bronze": "One Delta table per source, loaded by ingestion/ (INSERT ... REPLACE WHERE).",
    "semantic": "Unity Catalog metric views: the certified metrics (semantic/databricks/).",
    "experiments": "Experiment results written by the rank_v2 analysis job (M4).",
}
VOLUME = "landing"  # /Volumes/<catalog>/raw/landing


def engine() -> str:
    value = os.environ.get("FLYWHEEL_ENGINE", "duckdb").lower()
    if value not in ("duckdb", "databricks"):
        raise SystemExit(f"FLYWHEEL_ENGINE must be duckdb or databricks, not {value!r}")
    return value


def on_databricks() -> bool:
    return engine() == "databricks"


def volume_path(*parts: str) -> str:
    return "/".join([f"/Volumes/{CATALOG}/raw/{VOLUME}", *parts])


def table(schema: str, name: str) -> str:
    return f"{CATALOG}.{schema}.{name}"
