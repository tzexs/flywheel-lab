"""Shared pieces of the join jobs: the input, the expected output and timing."""

from __future__ import annotations

import time
from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession

from experimentation.spark import DATA_DIR, mart_path

OUTPUT_DIR = DATA_DIR / "lake" / "experiments"


def requests(spark: SparkSession) -> DataFrame:
    return spark.read.parquet(mart_path("fct_ranking_requests")).select("request_id", "destination")


def activities(spark: SparkSession) -> DataFrame:
    return spark.read.parquet(mart_path("dim_activities")).select("destination", "price_eur")


def timed(name: str, job: Callable[[], None]) -> float:
    started = time.monotonic()
    job()
    seconds = time.monotonic() - started
    print(f"{name}: {seconds:.1f} s")
    return seconds
