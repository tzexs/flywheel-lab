"""The PySpark estimator must match statsmodels to 1e-6 (spec M4).

The data is generated here (numpy), so the test does not need `make generate`:
visitors with heavy-tailed request counts and a per-visitor random effect, which is
exactly the situation where naive and clustered SEs disagree (P1).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from experimentation.clustered_se import estimate_effect
from experimentation.validate import RTOL, compare, statsmodels_reference


@pytest.fixture(scope="module")
def spark():
    from experimentation.spark import spark_session

    session = spark_session("test_clustered_se")
    yield session
    session.stop()


def clustered_data(seed: int, n_visitors: int = 800) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    sizes = np.minimum(rng.pareto(1.2, n_visitors).astype(int) + 1, 200)
    treated = rng.integers(0, 2, n_visitors)  # randomized per visitor
    visitor_effect = rng.normal(0, 0.3, n_visitors)
    rows = []
    for v, (size, t, u) in enumerate(zip(sizes, treated, visitor_effect, strict=True)):
        y = 0.8 + 0.01 * t + u + rng.normal(0, 0.2, size)
        rows += [(f"v{v}", int(t), float(val)) for val in y]
    return pd.DataFrame(rows, columns=["visitor_id", "treatment", "y"])


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_matches_statsmodels(spark, seed):
    pdf = clustered_data(seed)
    est = estimate_effect(spark.createDataFrame(pdf), "y", "treatment", "visitor_id")
    diffs = compare(est, statsmodels_reference(pdf, "y"))
    assert max(diffs.values()) <= RTOL, diffs


def test_clustering_widens_the_ci_when_visitors_repeat(spark):
    pdf = clustered_data(seed=7)
    est = estimate_effect(spark.createDataFrame(pdf), "y", "treatment", "visitor_id")
    assert est.n_clusters == pdf["visitor_id"].nunique()
    assert est.se_clustered > 3 * est.se_naive


def test_one_row_per_cluster_gives_almost_naive_se(spark):
    """Visitor-level metrics: clustering by visitor changes (almost) nothing."""
    rng = np.random.default_rng(0)
    pdf = pd.DataFrame(
        {
            "visitor_id": [f"v{i}" for i in range(2000)],
            "treatment": rng.integers(0, 2, 2000),
            "y": rng.normal(10, 2, 2000),
        }
    )
    est = estimate_effect(spark.createDataFrame(pdf), "y", "treatment", "visitor_id")
    assert est.se_clustered == pytest.approx(est.se_naive, rel=0.1)
