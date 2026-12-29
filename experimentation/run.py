"""Analyse the rank_v2 experiment: `make experiment` (or `python -m experimentation.run`).

For each metric: the effect of variant B, with naive and visitor-clustered 95% CIs and
p-values, and a verdict. Writes
- data/lake/experiments/fct_experiment_results  (Delta; one row per experiment x metric)
- docs/experiment_report.md                     (Markdown, generated: do not edit by hand)

Inputs are the Parquet marts dbt writes for Spark (data/lake/marts/). As a Databricks job
(phase 8, databricks.yml) it reads flywheel.marts.* and writes flywheel.experiments.*.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from experimentation.clustered_se import EffectEstimate, estimate_effect
from experimentation.report import write_report
from experimentation.spark import (
    CATALOG,
    DATA_DIR,
    ON_DATABRICKS,
    REPO_ROOT,
    read_mart,
    spark_session,
)

EXPERIMENT_ID = "rank_v2"
RESULTS_TABLE = DATA_DIR / "lake" / "experiments" / "fct_experiment_results"
REPORT_PATH = REPO_ROOT / "docs" / "experiment_report.md"
ALPHA = 0.05


@dataclass(frozen=True)
class Metric:
    name: str
    grain: str  # what one row is
    mart: str
    description: str


METRICS = [
    Metric("ndcg_at_10", "search request", "fct_ranking_requests", "Ranking quality (NDCG@10)"),
    Metric("booked", "search request", "fct_ranking_requests", "Request led to a booking"),
    Metric(
        "revenue_eur",
        "visitor",
        "fct_experiment_visitor_outcomes",
        "Net revenue per exposed visitor (EUR)",
    ),
]


def load(spark: SparkSession, metric: Metric) -> DataFrame:
    df = read_mart(spark, metric.mart).where(F.col("experiment_id") == EXPERIMENT_ID)
    return df.withColumn("treatment", (F.col("variant") == "B").cast("int"))


def verdict(est: EffectEstimate, kind: str) -> str:
    if est.p_value(kind) >= ALPHA:
        return "not enough evidence"
    return "ship" if est.effect > 0 else "do not ship (B is worse)"


def to_row(metric: Metric, est: EffectEstimate, computed_at: datetime) -> dict:
    naive_lo, naive_hi = est.ci("naive")
    cl_lo, cl_hi = est.ci("clustered")
    return {
        "experiment_id": EXPERIMENT_ID,
        "metric": metric.name,
        "grain": metric.grain,
        "description": metric.description,
        "n_rows": est.n_rows,
        "n_clusters": est.n_clusters,
        "control_mean": est.control_mean,
        "effect": est.effect,
        "relative_effect": est.relative_effect,
        "se_naive": est.se_naive,
        "se_clustered": est.se_clustered,
        "ci_naive_low": naive_lo,
        "ci_naive_high": naive_hi,
        "ci_clustered_low": cl_lo,
        "ci_clustered_high": cl_hi,
        "p_naive": est.p_value("naive"),
        "p_clustered": est.p_value("clustered"),
        "verdict_naive": verdict(est, "naive"),
        "verdict": verdict(est, "clustered"),
        "computed_at": computed_at,
    }


def write_results_databricks(spark: SparkSession, rows: list[dict]) -> str:
    """Same idempotent replace on Unity Catalog: overwrite with replaceWhere on the experiment."""
    name = f"{CATALOG}.experiments.fct_experiment_results"
    df = spark.createDataFrame(rows)
    if spark.catalog.tableExists(name):
        writer = df.write.mode("overwrite").option(
            "replaceWhere", f"experiment_id = '{EXPERIMENT_ID}'"
        )
    else:
        writer = df.write.mode("overwrite")
    writer.saveAsTable(name)
    return name


def write_results(rows: list[dict], table: Path = RESULTS_TABLE) -> None:
    """Replace this experiment's rows in the Delta table (idempotent, like bronze)."""
    from deltalake import write_deltalake

    table.parent.mkdir(parents=True, exist_ok=True)
    data = pa.Table.from_pylist(rows)
    if not (table / "_delta_log").exists():
        write_deltalake(str(table), data)
        return
    write_deltalake(
        str(table), data, mode="overwrite", predicate=f"experiment_id = '{EXPERIMENT_ID}'"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-report", action="store_true", help="skip docs/experiment_report.md")
    args = parser.parse_args()

    spark = spark_session("experiment_rank_v2")
    computed_at = datetime.now(UTC).replace(microsecond=0)
    rows = []
    for metric in METRICS:
        est = estimate_effect(load(spark, metric), metric.name, "treatment", "visitor_id")
        rows.append(to_row(metric, est, computed_at))
        print(
            f"{metric.name:12} effect {est.effect:+.5f}  "
            f"p naive {est.p_value('naive'):.2g}  p clustered {est.p_value('clustered'):.2g}  "
            f"-> {rows[-1]['verdict']} (naive would say: {rows[-1]['verdict_naive']})"
        )
    if ON_DATABRICKS:  # phase 8: a Databricks job; the report is generated locally
        print(f"Wrote {len(rows)} rows to {write_results_databricks(spark, rows)}")
        return
    spark.stop()

    write_results(rows)
    print(f"Wrote {len(rows)} rows to {RESULTS_TABLE.relative_to(REPO_ROOT)}")
    if not args.no_report:
        write_report(rows, REPORT_PATH)
        print(f"Wrote {REPORT_PATH.relative_to(REPO_ROOT)}")


if __name__ == "__main__":
    main()
