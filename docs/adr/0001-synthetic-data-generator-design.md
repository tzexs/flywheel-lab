# 0001 — Synthetic data generator design

**Status:** accepted (phase 1)

## Context
Every later module needs realistic Growth data with *known* problems in it, so
that each demo has a ground truth ("the profiler should find the Rome skew").
It must be reproducible, run in under ~2 minutes on a laptop, and be easy to
explain line by line.

## Decision
- **NumPy, vectorized, column by column.** Each entity is built as NumPy arrays
  (no per-row Python loops) and turned into a PyArrow table. The default 90-day
  dataset (~390k search requests) generates and writes in about 5 seconds on the
  development laptop.
- **One named random stream per module** (`rng_for(seed, "search")`, seeded by
  `[seed, crc32(name)]`). Changing how CRM emails are generated does not move
  the experiment results, so the P1 tuning stays stable while other modules evolve.
- **Pure `generate(cfg) -> dict[str, Table]`, separate `write_all`.** Tests use
  the in-memory tables (fast) and also check the written landing layout.
- **Config in YAML, validated by pydantic.** Typos and weights that do not sum
  to 1 fail at startup.
- **Hidden ground truth is shipped in the data** (`relevance_labels` on each
  search request), clearly marked as something real logs would not have. It is
  what lets dbt compute NDCG@10.
- **Planted problems are tested**, one test per problem, in `generator/tests/`.

## Alternatives considered
- *Faker / row-by-row Python*: more readable per row but 50–100× slower at this
  volume, and Faker adds nothing we need (we don't need fake names; no PII).
- *Polars or pandas*: fine, but NumPy + PyArrow is enough and keeps the
  dependency list short. Arrow is also what delta-rs uses in phase 2.
- *Generating directly in Spark*: heavier, needs a JVM for a simple batch job.

## Consequences
- Simplifications to be honest about: every visitor searches at least once;
  campaigns run every day; repeated searches return an identical ranking; booking
  probability depends only on the clicked result's relevance.
- Changing `seed` or volumes can break the P1 test (see ADR 0002), which is
  intended: the test tells you the demo would no longer show the problem.
