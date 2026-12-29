"""OLS treatment effect with naive and visitor-clustered standard errors, in PySpark.

Model: y = b0 + b1 * treatment + e, with treatment in {0, 1}. b1 is the effect.

Why clustered standard errors (P1, ADR 0016):
- the metric is measured per search request, but visitors are randomized;
- a few visitors make hundreds of requests, and their requests are correlated;
- naive OLS treats every request as independent, so it underestimates the
  uncertainty and declares tiny effects "significant".
The cluster-robust (sandwich) estimator sums the residuals per visitor first, so a
visitor with 400 requests counts as one independent unit of information.

Scaling: nothing row-level is collected to the driver. Spark computes
1. sums for X'X and X'y            (one aggregation over all rows),
2. per-visitor residual sums       (groupBy visitor, then one aggregation),
and the driver only does 2x2 matrix algebra on those few numbers.

The result matches statsmodels `OLS(...).fit(cov_type="cluster", ...)`, including its
small-sample correction (see experimentation/validate.py and the tests).
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass

import numpy as np
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

Z_95 = 1.959963984540054  # two-sided 95% normal quantile


@dataclass(frozen=True)
class EffectEstimate:
    """One metric's treatment effect with both kinds of uncertainty."""

    n_rows: int
    n_clusters: int
    control_mean: float  # b0
    effect: float  # b1 (treatment minus control)
    se_naive: float
    se_clustered: float

    @property
    def relative_effect(self) -> float:
        return self.effect / self.control_mean if self.control_mean else float("nan")

    def ci(self, kind: str) -> tuple[float, float]:
        se = self.se_naive if kind == "naive" else self.se_clustered
        return self.effect - Z_95 * se, self.effect + Z_95 * se

    def p_value(self, kind: str) -> float:
        """Two-sided p-value with the normal distribution, like statsmodels' cluster fit."""
        se = self.se_naive if kind == "naive" else self.se_clustered
        return math.erfc(abs(self.effect / se) / math.sqrt(2))

    def as_dict(self) -> dict:
        return asdict(self)


def estimate_effect(df: DataFrame, y: str, treatment: str, cluster: str) -> EffectEstimate:
    """Fit y ~ 1 + treatment on a Spark DataFrame; cluster the SEs by `cluster`.

    `treatment` must be 0/1 and `y` numeric; rows with a null y are dropped.
    """
    data = df.select(
        F.col(y).cast("double").alias("y"),
        F.col(treatment).cast("double").alias("t"),
        F.col(cluster).alias("g"),
    ).where(F.col("y").isNotNull())

    # 1. X'X and X'y, with X = [1, t]. For a 0/1 t: t*t = t.
    s = data.agg(
        F.count("*").alias("n"),
        F.sum("t").alias("st"),
        F.sum("y").alias("sy"),
        F.sum(F.col("t") * F.col("y")).alias("sty"),
    ).first()
    n, st, sy, sty = int(s["n"]), float(s["st"]), float(s["sy"]), float(s["sty"])
    xtx = np.array([[n, st], [st, st]])
    xty = np.array([sy, sty])
    xtx_inv = np.linalg.inv(xtx)
    b0, b1 = xtx_inv @ xty

    # 2. Residuals e = y - b0 - b1*t. Per cluster g, the score X_g'e_g = [sum e, sum t*e].
    resid = data.withColumn("e", F.col("y") - F.lit(b0) - F.lit(b1) * F.col("t"))
    per_cluster = resid.groupBy("g").agg(
        F.sum("e").alias("s0"),
        F.sum(F.col("t") * F.col("e")).alias("s1"),
        F.sum(F.col("e") * F.col("e")).alias("ee"),
    )
    m = per_cluster.agg(
        F.count("*").alias("n_clusters"),
        F.sum(F.col("s0") * F.col("s0")).alias("m00"),
        F.sum(F.col("s0") * F.col("s1")).alias("m01"),
        F.sum(F.col("s1") * F.col("s1")).alias("m11"),
        F.sum("ee").alias("sse"),
    ).first()
    n_clusters = int(m["n_clusters"])
    k = 2  # parameters: b0, b1

    # Naive (classical) OLS: sigma^2 * (X'X)^-1.
    sigma2 = float(m["sse"]) / (n - k)
    cov_naive = sigma2 * xtx_inv

    # Cluster-robust sandwich: bread * meat * bread, with the usual small-sample
    # correction G/(G-1) * (N-1)/(N-K) (statsmodels' default for cov_type="cluster").
    meat = np.array([[m["m00"], m["m01"]], [m["m01"], m["m11"]]], dtype=float)
    correction = n_clusters / (n_clusters - 1) * (n - 1) / (n - k)
    cov_clustered = correction * xtx_inv @ meat @ xtx_inv

    return EffectEstimate(
        n_rows=n,
        n_clusters=n_clusters,
        control_mean=float(b0),
        effect=float(b1),
        se_naive=math.sqrt(cov_naive[1, 1]),
        se_clustered=math.sqrt(cov_clustered[1, 1]),
    )
