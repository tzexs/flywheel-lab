# 0016 — Clustered standard errors in PySpark, from aggregates, validated against statsmodels

**Status:** accepted (phase 4)

## Context
rank_v2 randomizes **visitors**, but NDCG@10 and `booked` are measured per **search request**.
Requests per visitor are heavy-tailed (P1, ADR 0002): a few visitors make hundreds of near-identical searches.
Naive OLS treats each request as independent evidence, so its standard error is far too small.
The GetYourGuide A/B testing post solves this with cluster-robust standard errors. They need to run at Spark scale.

## Decision
- **Model:** `y = b0 + b1 * treatment`. With a 0/1 treatment, b1 is exactly mean(B) − mean(A). Writing it as OLS gives the standard errors and extends to covariates (CUPED, etc.) later.
- **Two Spark passes, only scalars reach the driver** (`experimentation/clustered_se.py`):
  1. one aggregation for X'X and X'y, giving b0 and b1;
  2. residuals, then `groupBy(visitor)` for each visitor's score `[Σe, Σt·e]`, then one aggregation of the outer products (the "meat").
  The driver does 2×2 matrix algebra. Nothing row-level is collected.
- **Same small-sample correction as statsmodels** `cov_type="cluster"`: `G/(G−1) · (N−1)/(N−K)`. p-values and 95% CIs use the normal distribution, as statsmodels does for that fit.
- **Validation two ways:**
  - `experimentation/tests/` compares against statsmodels on generated clustered data. It needs no `make generate`, so CI can run it.
  - `python -m experimentation.validate` compares on a sample of the real marts, sampled by whole visitors.
  The spec requires 1e-6 relative tolerance; the measured difference is about 1e-12.
- **Results** go to the Delta table `data/lake/experiments/fct_experiment_results`, written with delta-rs and replacing the experiment's rows by predicate. The rows are tiny, so they are collected and written from the driver; that avoids adding the delta-spark JAR. `docs/experiment_report.md` is generated from the same rows.
- **Verdict rule:** "ship" only if the clustered p < 0.05 and the effect is positive. The naive verdict is stored next to it to show what would have gone wrong.

## Alternatives considered
- *Delta method on visitor-level ratios*: equivalent for a simple difference of means. The GYG post chose clustered SEs because they plug into regression (covariates, several metrics) with one formula.
- *Aggregating to visitor level first (mean NDCG per visitor)*: valid, but it answers a different question, because it weights visitors and not requests.
- *Bootstrap by visitor*: works, but costs hundreds of Spark jobs for the same answer.
- *Collecting to pandas + statsmodels*: simplest, but does not scale. It is kept as the reference in the validation.

## Consequences
- With this data, naive says **ship** for NDCG (p ≈ 1e-33). Clustered says **not enough evidence** (p ≈ 0.13), because the SE is 8× larger. This is P1 working as designed.
- Visitor-level revenue has one row per visitor, so the two SEs coincide (cluster size 1). The test suite checks that too.
- The Airflow DAG `growth_experimentation_analysis` reruns it daily after the experimentation dbt DAG. The image now includes Java 17 and PySpark.
