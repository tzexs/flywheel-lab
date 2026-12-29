# 0020 — Databricks as a second engine: same code, Unity Catalog, metric views

**Status:** accepted (phase 8). Built, tested offline, then run end to end on the workspace on 2026-12-26.

## Context
GetYourGuide runs dbt and Airflow/Cosmos on Databricks. Phases 1–7 run on DuckDB to stay free and local. The owner created a Databricks trial workspace, which is **serverless only** (`compute_mode: SERVERLESS`, AWS eu-central-1). The goal is to run tables, the pipeline and the agents there without losing the local version.

## Decision
**One codebase, two engines, chosen by configuration.** `FLYWHEEL_ENGINE=databricks` (Python) and a dbt target (`databricks`, `databricks_dev`, `databricks_sp`) switch the engine. DuckDB stays the default, so `make ci` and the local quickstart do not change.

| Layer | DuckDB (phases 1–7) | Databricks (phase 8) |
|---|---|---|
| Landing | `data/landing/` | Volume `/Volumes/flywheel/raw/landing/_uploads/` |
| Bronze | delta-rs folders, predicate overwrite | `flywheel.bronze.*` UC Delta tables, `INSERT ... REPLACE WHERE`, `CLUSTER BY` date |
| dbt | dbt-duckdb, `delta_scan` sources | dbt-databricks 1.13.2 on a serverless SQL warehouse |
| Spark marts | Parquet (`materialized='external'`) | plain UC tables, Spark reads `spark.table()` |
| Semantic layer | `metrics.yml` + `query_builder` | **UC metric views** + `MEASURE()` (`semantic/databricks/`) |
| Experiment | local PySpark | serverless job task (`databricks.yml`) |
| Orchestration | Airflow + Cosmos, 1-slot pool | same DAGs, `FLYWHEEL_DBT_TARGET=databricks_sp`, no pool; or the bundle job |
| Delta maintenance | OPTIMIZE/VACUUM operator | skipped: predictive optimization on managed tables |

Details:
- **Ingestion keeps its connectors on the laptop** and pushes batches to the Volume, then loads them with SQL on the warehouse (`ingestion/databricks_bronze.py`). This is how Fivetran or Airbyte load a lakehouse. Idempotency is the same idea as locally: `REPLACE WHERE` atomically swaps one date window. State is per engine (`data/state_databricks/`).
- **dbt differences live in `dbt/macros/cross_engine.sql` and `ndcg.sql`** via `adapter.dispatch`: list functions (NDCG), `hash() % 100` vs `pmod(hash(), 100)`, `date + n` vs `date_add`. Everything else was rewritten once in SQL both engines accept: `union all by name` → explicit columns, `max(bool)` → `bool_or`, `date_diff` → `dbt.datediff`. `delete+insert` becomes `merge` on the same `unique_key`. The local build is unchanged: PASS=136 WARN=1 (P3) after the edits.
- **Metric views are the semantic layer on Databricks.** There are seven views, one per *conformed grain* (bookings, search, ad spend, acquisition, retention, visitors, experiment). Every measure has the exact name of a certified metric in `metrics.yml`.
  - ROAS and CAC divide numbers from three facts. A metric view has one source, so `mv_acquisition` uses a `UNION ALL` source at (date, platform) grain, and the ratio is a ratio of sums, as in `query_builder`.
  - The query contract does not change: `semantic/databricks/backend.py` compiles the same `MetricQuery` into `SELECT ... MEASURE(metric) FROM view WHERE period_date BETWEEN :start AND :end`, with named parameters. The agents, tools, tiers and benchmark run untouched.
- **Two definitions, one test.** `metrics.yml` (DuckDB) and the metric views (Databricks) could drift. Two checks prevent it:
  1. offline, an emulator evaluates each view's own YAML expressions on DuckDB and must match `query_builder` on every benchmark query (`semantic/tests/test_databricks_backend.py`);
  2. online, `make dbx-parity` runs every benchmark query on both engines and fails on any difference above 1e-9 relative.
- **Auth: no tokens in code.**
  - The CLI profile is created by `databricks auth login`, which the owner runs.
  - dbt on the laptop uses `auth_type: oauth`, its own browser login.
  - Airflow in Docker uses a service principal (`databricks_sp`, client id and secret in `.env`).
  - The bundle job uses the job identity.

## Consequences
- **The M6 debugger stays local.** Serverless compute does not expose Spark event logs or let us set `spark.sql.autoBroadcastJoinThreshold` or disable AQE, so the P2 bad join cannot be reproduced there. A classic cluster with log delivery to a Volume would bring it back; the workspace has none.
- **dbt unit tests stay DuckDB-only** (fixtures are DuckDB SQL). The Databricks dialect is covered instead by:
  - `dbx/tests/test_sql_dialects.py`: renders the `databricks__` macros and runs them on local Spark SQL against the DuckDB versions;
  - the parity check.
- **Costs:** the serverless warehouse is 2X-Small with a 10-minute auto-stop, and the job has no schedule.

## Alternatives considered
- *A separate Databricks repo / branch*: two copies of the models would drift, and the story would become "I rewrote it". One codebase shows that the engine is a deployment detail.
- *Generate the metric views from `metrics.yml`*: one source of truth, but a generator is one more layer to maintain and debug. The views are hand-written YAML that is easy to review, and parity tests make drift impossible to miss.
- *Auto Loader / Lakeflow Declarative Pipelines for bronze*: the Databricks-native ingestion, but it would replace the M1 connectors instead of reusing them. This is the next step in production (see README "Limitations").
- *Only Lakeflow Jobs, no Airflow*: possible with the bundle, but GYG's published setup is Airflow + Cosmos, so both are kept.

## Status of verification
Done without the workspace:
- local dbt build unchanged;
- 100 pytest tests, including 12 new ones: dialect tests on Spark SQL, the metric-view emulator against `query_builder` on all benchmark queries, and the bronze SQL with a fake client;
- `databricks.yml` validated against the CLI's bundle JSON schema;
- `dbt parse --target databricks` passes.

Run on the workspace on 2026-12-26 (`flywheel-ws`, serverless):
- `make dbx-setup`: warehouse `flywheel-serverless`, catalog, 4 schemas and the Volume, all created on the first try.
- `make dbx-ingest`: 11 bronze tables in 57.2 s, and **row counts identical to local bronze (11/11)**. Reloading 2026-11-20 with `REPLACE WHERE` kept 19,280 bookings, all with unique ids.
- `make dbx-dbt`: **PASS=133 WARN=1 ERROR=0** in 58.5 s. The warning is the same P3 orphan test (44 rows) as locally. The 3 missing from the local 137 are the DuckDB-only unit tests.
- `make dbx-metric-views`: 7 metric views created, each answering `MEASURE()`.
- `make dbx-parity`: **33 benchmark queries, 0 differences** at rtol 1e-9, in 24 s (`docs/databricks_parity.md`).
- `make dbx-deploy dbx-job`: bundle validated and deployed. The job (dbt_build → analyse_rank_v2) took 2 min 25 s and gave the same experiment result as locally: NDCG naive p 1.3e-33 vs clustered p 0.13, SE ratio 8.01.
