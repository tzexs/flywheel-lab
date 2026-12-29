"""Check the PySpark estimator against statsmodels on a sample of the real data.

    uv run python -m experimentation.validate [--sample-visitors 3000]

statsmodels reference: OLS(y, [1, t]).fit(cov_type="cluster", cov_kwds={"groups": visitor}).
Coefficients and both SEs must match to 1e-6 relative tolerance. The sample is taken by
visitor (whole clusters), so it is a valid smaller experiment.
"""

from __future__ import annotations

import argparse

import numpy as np
import pandas as pd
import statsmodels.api as sm
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from experimentation.clustered_se import EffectEstimate, estimate_effect
from experimentation.run import METRICS, load
from experimentation.spark import spark_session

RTOL = 1e-6


def statsmodels_reference(pdf: pd.DataFrame, y: str) -> dict[str, float]:
    X = sm.add_constant(pdf["treatment"].astype(float))
    yv = pdf[y].astype(float)
    groups = pd.factorize(pdf["visitor_id"])[0]
    naive = sm.OLS(yv, X).fit()
    clustered = sm.OLS(yv, X).fit(cov_type="cluster", cov_kwds={"groups": groups})
    return {
        "control_mean": naive.params.iloc[0],
        "effect": naive.params.iloc[1],
        "se_naive": naive.bse.iloc[1],
        "se_clustered": clustered.bse.iloc[1],
    }


def compare(est: EffectEstimate, ref: dict[str, float]) -> dict[str, float]:
    """Relative difference per quantity."""
    return {k: abs(getattr(est, k) - v) / abs(v) for k, v in ref.items()}


def validate_frame(df: DataFrame, y: str) -> dict[str, float]:
    est = estimate_effect(df, y, "treatment", "visitor_id")
    pdf = df.select(y, "treatment", "visitor_id").where(F.col(y).isNotNull()).toPandas()
    return compare(est, statsmodels_reference(pdf, y))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample-visitors", type=int, default=3000)
    args = parser.parse_args()

    spark = spark_session("validate_clustered_se")
    failures = 0
    for metric in METRICS:
        df = load(spark, metric)
        visitors = (
            df.select("visitor_id").distinct().orderBy("visitor_id").limit(args.sample_visitors)
        )
        sample = df.join(visitors, "visitor_id")
        diffs = validate_frame(sample, metric.name)
        worst = max(diffs.values())
        ok = worst <= RTOL and not np.isnan(worst)
        failures += not ok
        status = "OK" if ok else "FAIL"
        print(f"{metric.name:12} max relative diff vs statsmodels {worst:.1e}  {status}")
    spark.stop()
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()
