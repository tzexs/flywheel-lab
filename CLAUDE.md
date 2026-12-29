# Flywheel Lab — notes for Claude Code

## Goal
A mini Growth data platform for a fictional travel-experiences marketplace,
built as an interview portfolio project. It answers one business question:
"Did the new ranking algorithm increase revenue per visitor, and how much did
it cost to acquire those visitors?" All data is synthetic.

The original spec (`PROJECT_SPEC.md`) is kept locally, git-ignored. Clarity beats cleverness: every line must be
easy to explain.

## How to work
- Build in phases (spec section 9). Stop at the end of each phase, run its
  checks, summarize, and wait for "next phase".
- Every significant decision gets an ADR in `docs/adr/NNNN-title.md`.
- Append to `docs/WALKTHROUGH.md` at the end of each phase, including shortcuts taken.
- Never put a performance number in docs unless it came from running the project.

## Commands
| Command | What it does |
|---|---|
| `make setup` | Install Python 3.11 + dependencies with `uv` |
| `make generate` | Write synthetic data to `data/landing/` and `data/mock_ads_api/` (~5 s) |
| `make ingest` | Load all 11 sources into Delta bronze `data/lake/bronze/` (resumes from `data/state/`); `SOURCE=`, `START=`, `END=` reload a window |
| `make dbt` | dbt build, prod target, full data → `data/warehouse.duckdb` + Parquet marts in `data/lake/marts/` |
| `make dbt-dev` / `make dbt-dev-defer` | Sampled dev build / build only changed models, defer to prod |
| `make warehouse-ui` | Browse `data/warehouse.duckdb` read-only in Harlequin (terminal SQL IDE); quit it before `make dbt` |
| `make sql Q="..."` | One read-only query on the warehouse; bronze Delta tables appear as `bronze.<table>` |
| `make dbt-cli ARGS="..."` | Any dbt command on prod; `START=`/`END=` set the incremental window vars |
| `make ads-api` | Serve the mock Ads API on :8008 (optional) |
| `make dbt-docs-draft` | LLM drafts of missing column docs → `dbt/column_docs_review.yml` (never edits YAML) |
| `make airflow-build` / `make airflow-up` / `make airflow-down` | Build the image / start Airflow 3 (UI http://localhost:8080, no login) / stop it |
| `make airflow-backfill` | Backfill all 7 DAGs for 2026-11-13..19 (`START=`, `END=`) and wait for the result |
| `make demo-late-data` | P4 demo: hold back 2026-11-20 product files, sensors wait, files land, SLO alert fires |
| `make airflow-status` / `make airflow-test` | Latest runs per DAG / DAG integrity tests inside the image |
| `make manifest` | Rewrite `airflow/include/manifest/manifest_simplified.json` after model changes (commit it) |
| `make experiment` / `make experiment-validate` | M4: rank_v2 naive vs clustered SEs → Delta results + `docs/experiment_report.md` / compare with statsmodels |
| `make spark-jobs` | M4: P2 bad vs fixed join (event logs in `data/spark-events/`) |
| `make metric M=roas START= END= DIM=` | M5 without an LLM: one certified metric through `semantic/query_builder.py` |
| `make ask Q="..."` | M5: router + domain agents (needs `ANTHROPIC_API_KEY`) |
| `make benchmark` | M5: deterministic checks; the 40 LLM questions only with a key → `docs/benchmark_results.md` |
| `make debug-spark LOG=<app or path>` / `make eval-debugger` | M6: profile + rule diagnosis / run the 4 bad jobs, expect 4/4 |
| `make dbx-login` / `make dbx-all` | Databricks (phase 8): print the CLI login / setup → ingest → dbt → metric views → parity |
| `make dbx-setup` / `dbx-ingest` / `dbx-dbt` / `dbx-metric-views` / `dbx-parity` | The `dbx-all` steps one by one (`FLYWHEEL_ENGINE=databricks`) |
| `make dbx-metric M=roas ...` / `make dbx-ask Q=...` | A certified metric via `MEASURE()` / the agents on the metric views |
| `make dbx-genie` / `make dbx-genie-eval` | Create/update the 4 domain Genie agents / run their benchmarks + refusals → `docs/genie_eval_results.md` (~7 min) |
| `make dbx-deploy` / `make dbx-job` | Asset Bundle (`databricks.yml`): deploy / run the dbt → experiment job |
| `make ci` | What `.github/workflows/ci.yml` runs (sampled `ci` dbt target) |
| `make test` | Run pytest (host; DAG integrity tests are skipped here, run `make airflow-test`) |
| `make lint` / `make format` | ruff check / auto-fix + format |
| `make clean` | Delete `data/`, `logs/` and dbt artifacts (`dbt/target`, `dbt/state`) |
| `make help` | List all targets |

Direct invocations: `uv run python -m generator [--config path] [--output dir]`,
`uv run python -m ingestion --source product --start 2026-11-20` (reload one day),
`cd dbt && DBT_PROFILES_DIR=. uv run dbt build --target prod --vars '{start_date: "2026-11-20", end_date: "2026-11-20"}'`
(needs `FLYWHEEL_DATA_DIR` set; the Makefile sets it).

Hands-on exercises with real expected outputs: `docs/LAB.md` (20 min). Demo: `docs/DEMO_SCRIPT.md`; Q&A: `docs/INTERVIEW_QA.md` (both local only, git-ignored). Keep their numbers in sync
when the generator or models change.

## Conventions
- Python 3.11, managed with `uv` (`uv.lock` committed, direct deps pinned with `==`).
  The repo is not a package (`[tool.uv] package = false`); modules run with `python -m`.
- `ruff` (lint + format, line length 100) and `pytest`; type hints on public functions.
- dbt: `snake_case`; `stg_`, `int_`, `fct_`, `dim_` prefixes; every model has a YAML entry.
- DAG ids: `growth_<domain>_<purpose>`. Domains: acquisition, conversion, retention, experimentation.
- No secrets in code. `.env.example` lists the optional `ANTHROPIC_API_KEY`,
  `FLYWHEEL_LLM_MODEL`, `SLACK_WEBHOOK_URL`.
- Every `make` target prints what it does.
- Generated data lives in `data/` (git-ignored, always reproducible).

## Key facts about the synthetic data
- Window: 2026-09-01 .. 2026-11-29 (90 days), seed 42, `generator/config.yaml`.
- Planted problems P1–P5 are asserted in `generator/tests/test_planted_problems.py`.
- FX rates live in one place: `dbt/seeds/fx_rates.csv` (generator and dbt both read it).
- `data/landing/_arrivals.json` says when each daily file "lands" (P4 late date: 2026-11-20).

## Gotchas
- DuckDB is pinned to 2.0.0: 2.0.1 has no `delta` extension for osx_amd64.
- Always use UTC in DuckDB (`SET TimeZone='UTC'`); the dbt profile does this.
- DuckDB has one writer per file: don't run two dbt commands on the same target at once.
- dbt-duckdb already has a macro named `external_location`; ours is `marts_location`.
- DuckDB's web UI (`ui` extension) has no osx_amd64 build for 2.0.0, and 1.5.x can't read 2.0 files;
  that is why `make warehouse-ui` uses Harlequin.
- dbt unit tests can't introspect `delta_scan` sources: use `format: sql` fixtures.
- Airflow runs in Docker with the repo mounted at the SAME absolute path (`FLYWHEEL_HOME`), so
  DuckDB views built in a container work on the host. Run `docker compose` through make (it
  exports `FLYWHEEL_HOME` and `AIRFLOW_UID`).
- Airflow's image has two Python envs: Airflow's own, and `/opt/flywheel-venv` (uv.lock pins) for
  dbt and ingestion. `HOME=/home/airflow` is required (set in compose).
- Cosmos 1.15 BUILD task ids are `<name>_<resource_type>_build` (e.g. `fct_bookings_model_build`).
- A DAG file must contain the words "airflow" and "dag" or Airflow silently skips it (safe mode).
- Stop Airflow's dbt work (or `make airflow-down`) before `make dbt` on the host: one DuckDB writer.
- Don't let the laptop sleep during a backfill: tasks lose heartbeats and fail. Re-run with `make airflow-backfill`.
- One transformation DAG per file in `airflow/dags/`: each task re-parses its file, and a Cosmos DAG takes seconds to build.
- PySpark needs Java 17 on the host (the Airflow image installs `openjdk-17-jre-headless`). Spark reads the Parquet marts, never DuckDB.
- Wrap Spark actions in `experimentation.spark.spark_step(spark, "label")`: it names stages `label at file.py:line` for the M6 debugger.
- The semantic layer's "today" is fixed at 2026-11-30 (`semantic/metrics.yml`): "last month" = October 2026.
- `FLYWHEEL_WAREHOUSE` / `FLYWHEEL_MARTS_DIR` point the semantic layer / Spark at another warehouse or marts folder (CI uses the `ci` target).
- Databricks (ADR 0020): workspace `flywheel-ws` is serverless only. `FLYWHEEL_ENGINE=databricks` switches Python code;
  dbt targets `databricks` / `databricks_dev` / `databricks_sp`. Unit tests are DuckDB-only (`--exclude-resource-type unit_test`).
- The CLI profile is `flywheel-ws` (workspace host). The older `flywheel` profile points at accounts.cloud.databricks.com and the CLI refuses to re-point it (`make dbx-login`).
- Metric views and `metrics.yml` are two definitions: change both, then `pytest semantic` (emulator) and `make dbx-parity`.
- Genie agents (ADR 0021) only read the metric views; their views and benchmarks are derived from `metrics.yml` and `benchmark.yaml`. After changing either: `make dbx-genie` then `make dbx-genie-eval`. There is no custom app (removed).
- dbt-databricks 1.13 needs pydantic<2.13 and dbt-adapters<1.25; `cryptography==48.0.1` is pinned because 51 has no Intel-Mac wheel.
- No paid LLM calls without asking the owner (`make benchmark` costs ~US$ 1.50). Credentials: ANTHROPIC_API_KEY or an `ant auth login` profile.

## Phase status
| Phase | Scope | Status |
|---|---|---|
| 1 | Skeleton, CLAUDE.md, uv, Makefile, generator + planted-problem tests | ✅ done |
| 2 | M1 ingestion to Delta bronze + M2 dbt | ✅ done |
| 3 | M3 Airflow + Cosmos | ✅ done |
| 4 | M4 experimentation | ✅ done |
| 5 | M5 conversational analytics | ✅ done (LLM benchmark 98%, run 2) |
| 6 | M6 Spark debugger | ✅ done |
| 7 | CI, README, docs, cleanup | ✅ done (workflow not run on GitHub: not a git repo) |
| 8 | Databricks: UC bronze, dbt-databricks, metric views, bundle, 4 Genie agents | ✅ done (run on workspace 2026-12-26: parity 33/33, job green; Genie agents 2026-12-27: 4/4 ≥ 90%; Slack app answers, via the old Growth space) |
