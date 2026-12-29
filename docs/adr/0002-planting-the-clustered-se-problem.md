# 0002 — How P1 (naive vs clustered standard errors) is planted

**Status:** accepted (phase 1; the PySpark analysis is phase 4)

## Context
GetYourGuide's ranking A/B article explains that search requests from the same
visitor are not independent, so request-level tests with classical standard
errors are over-confident. The spec asks for data where, with the fixed seed,
the naive SE gives p < 0.05 and the visitor-clustered SE gives p > 0.05 on at
least one headline metric.

## Decision
- Randomization is by **visitor** (50/50), and requests are analysed at request level.
- Each visitor has 1 + Poisson(1) search **intents** and a **heavy-tailed**
  number of requests: `1 + floor(Lomax(1.15) * 2.5)`, capped at 400. Each
  request repeats one of the visitor's intents, and a repeated intent returns
  the **same ranking**. So the number of truly independent units is far smaller
  than the number of rows.
- Rankers order candidates by `relevance + sigma * noise`. Control uses
  sigma = 1.30, variant B sigma = 1.28 with the *same* noise draw: "the same
  ranker, slightly less noisy", which gives a small true NDCG@10 lift.
- `ranker_noise_treatment` was tuned by measuring, not by hand-picking a result.
  With the committed config, statsmodels on the rank_v2 requests gave (run on
  2026-12-16): ~185.5k requests from ~21.3k visitors, NDCG lift ≈ +0.0068,
  naive SE ≈ 0.00056 (p < 0.0001), clustered SE ≈ 0.0045 (p ≈ 0.13).
  The test asserts the inequalities, not these exact numbers.

## Alternatives considered
- *A visitor-level random effect added to NDCG*: also creates correlation, but
  "people repeat the same search" is the mechanism the article describes and is
  easier to explain.
- *A bigger true lift*: then both SEs would be significant and the demo would
  show nothing.

## Consequences
- The observed lift includes chance imbalance between the groups (with equal
  noise the measured "lift" is already about +0.005); that is exactly why the
  correct SE matters.
- Phase 4 validates the PySpark clustered SE against statsmodels on this data.
