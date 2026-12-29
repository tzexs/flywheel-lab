"""One place that builds the local SparkSession, with event logging on (input for M6)."""

from __future__ import annotations

import inspect
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import SparkSession

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = Path(os.environ.get("FLYWHEEL_DATA_DIR", REPO_ROOT / "data"))
MARTS_DIR = Path(os.environ.get("FLYWHEEL_MARTS_DIR", DATA_DIR / "lake" / "marts"))
EVENT_LOG_DIR = DATA_DIR / "spark-events"
# Phase 8: inside a Databricks job the runtime sets DATABRICKS_RUNTIME_VERSION.
ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
CATALOG = os.environ.get("FLYWHEEL_CATALOG", "flywheel")


def spark_session(app_name: str, conf: dict[str, str] | None = None) -> SparkSession:
    """A local Spark that writes an event log per application to data/spark-events/.

    `conf` overrides defaults; the bad jobs use it to switch off broadcast joins, etc.
    On Databricks the session already exists (serverless compute manages its own
    configuration and event logs), so it is returned as is.
    """
    if ON_DATABRICKS:
        return SparkSession.builder.getOrCreate()
    EVENT_LOG_DIR.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("FLYWHEEL_SPARK_MASTER", "local[4]"))
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", EVENT_LOG_DIR.as_uri())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")  # small data: 200 would be mostly empty
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "2g")
    )
    for key, value in (conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_mart(spark: SparkSession, name: str):
    """A dbt mart: Parquet file locally, Unity Catalog table on Databricks."""
    if ON_DATABRICKS:
        return spark.table(f"{CATALOG}.marts.{name}")
    return spark.read.parquet(mart_path(name))


def mart_path(name: str) -> str:
    """Parquet marts written by dbt (materialized='external')."""
    path = MARTS_DIR / f"{name}.parquet"
    if not path.exists():
        raise SystemExit(f"{path} not found: run `make dbt` first.")
    return str(path)


@contextmanager
def spark_step(spark: SparkSession, description: str) -> Iterator[None]:
    """Label the Spark jobs started inside this block with a Python call site.

    PySpark stages are otherwise named after Java frames ("parquet at
    NativeMethodAccessorImpl.java:0"). Spark uses the local property callSite.short as the
    stage name, so event logs then say e.g. "write supply at bad_join_job.py:38", and the
    M6 debugger can map a slow stage to a source line.
    """
    caller = inspect.stack()[2]  # [0] this function, [1] contextmanager, [2] the `with` line
    site = f"{description} at {Path(caller.filename).name}:{caller.lineno}"
    sc = spark.sparkContext
    sc.setLocalProperty("callSite.short", site)
    sc.setLocalProperty("callSite.long", f"{caller.filename}:{caller.lineno}")
    try:
        yield
    finally:
        sc.setLocalProperty("callSite.short", None)
        sc.setLocalProperty("callSite.long", None)
