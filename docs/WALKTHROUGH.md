# Walkthrough

A guided tour of the codebase in the order the data flows. Each section says
which files to read, in which order, and what to notice. A new section is added
at the end of every build phase.

Prefer doing to reading? `docs/LAB.md` has five 20-minute exercises that run
the commands and break things on purpose.

---

## 1. Synthetic data generator (`generator/`) — phase 1

Everything starts here: a fictional marketplace with 90 days of visitors,
searches, clicks, bookings, ad spend and CRM emails, with five problems planted
on purpose (P1–P5) so that later modules have something real to find.

### Read these files in this order
1. `generator/config.yaml` — every knob, with comments. Note the sections named
   after planted problems (`experiment`, `currency_mixup`, `ad_spend`, `late_arrival`).
2. `generator/config.py` — pydantic models for the YAML, plus cross-field checks
   (weights sum to 1, planted dates are inside the window).
3. `generator/common.py` — the conventions: timestamps as int64 microseconds,
   `rng_for(seed, name)` for independent random streams, helpers for ids and Arrow arrays.
4. `generator/generate.py` — the entry point. `generate()` shows the dependency
   order between entities in ten lines.
5. `generator/catalog.py` — activities (catalog less skewed than demand) and campaigns.
6. `generator/visitors.py` — visitors and sessions. Notice the "cumulative gap
   within a group" trick used to place returning sessions without a Python loop.
7. `generator/search.py` — the heart of P1 and P2: intents, heavy-tailed repeated
   requests, two rankers that differ only in noise, the experiment window, and
   position-biased clicks.
8. `generator/metrics.py` — NDCG@10 (dbt will re-implement it in phase 2).
9. `generator/bookings.py` — search and non-search bookings, and the P5 USD week.
10. `generator/marketing.py` — ad spend with orphan campaigns (P3), CRM emails.
11. `generator/writer.py` — the landing layout and the `_arrivals.json` manifest (P4).
12. `generator/tests/test_planted_problems.py`, then `test_generator_output.py`.

### What to notice
- **P1** is created by *behaviour*, not by tweaking a p-value: a visitor repeats
  the same intent many times and sees the same ranking, so 185k requests carry
  far less information than their count suggests. The test fits the same OLS
  twice with statsmodels: naive (significant) and clustered by visitor (not).
- **P2**: the catalog uses `sqrt(weight)` per destination while searches use the
  raw weight, so Rome's share of *searches* (~47%) is much bigger than its share
  of *activities* (~20%). That is the skewed join key for the Spark jobs.
- **P3**: orphan ad-spend rows are *added*, not overwritten, so (date, campaign)
  stays unique and only the foreign key is broken.
- **P4** is metadata: every file is written, and `_arrivals.json` says one date's
  product events arrive at 11:00 instead of 01:00 (the run starts at 03:00).
- **P5**: the amounts are USD but the columns are still called `*_eur`. The
  only clue is the `currency` column. FX rates come from `dbt/seeds/fx_rates.csv`,
  shared with dbt.
- `relevance_labels` is hidden ground truth that real logs would not have.

### Run it
```bash
make generate        # ~5 s, writes data/landing and data/mock_ads_api
make test            # 31 tests, ~11 s
```

### Shortcuts taken in phase 1 (say these honestly)
- Every visitor searches at least once; real traffic has many non-searchers.
- Every campaign spends every day; no paused campaigns or budget caps.
- A repeated search returns an identical ranking (real rankers have some
  randomness and inventory changes).
- Booking probability depends only on the clicked result's relevance, not on
  price, device or country. Click and booking volumes are plausible, not calibrated.
- Visitor ids are not linked to ad clicks: paid visitors get a random campaign
  of their platform.
- The P1 test uses statsmodels; the PySpark implementation comes in phase 4.
- The P1 tuning (treatment noise 1.28) was found by a quick sweep over a few
  values, measured with statsmodels; the sweep script is not part of the repo.

---

## 2. Ingestion to Delta bronze (`ingestion/`) — phase 2

Landing files and a mock Ads API go into Delta tables under `data/lake/bronze/`,
one table per source, with delta-rs (no JVM).

### Read these files in this order
1. `ingestion/registry.py` — the 11 sources, grouped as the Airflow ingestion DAGs will be.
2. `ingestion/connectors/base.py` — the `Connector` interface and `run()`: window
   from state or explicit dates, metadata, write, save state. All sources share this.
3. `ingestion/bronze.py` — `replace_date_range()` (idempotent overwrite with a
   predicate) and the `_loaded_at` / `_source` / `_batch_id` columns.
4. `ingestion/mock_ads_api/app.py` — Google- and Meta-shaped JSON with pagination.
5. `ingestion/connectors/http.py` — in-process vs real HTTP, retries.
6. `ingestion/connectors/ads.py` — pydantic models per API row, flattening to bronze.
7. `ingestion/connectors/landing.py` — daily Parquet files; missing file = error.
8. `ingestion/__main__.py` — the CLI (`make ingest`).
9. `ingestion/tests/test_ingestion.py`.

### What to notice
- Google sends money as `cost_micros` (int64 as a string), Meta as `spend` ("12.34").
  Bronze keeps both as-is; staging unifies them. Bronze = faithful copy.
- Re-running a day replaces that day in one Delta commit; the test checks row
  counts and that only the re-run day carries the new `_batch_id`.
- Deleted campaigns (P3) flow through untouched: bronze has no opinion on
  quality; dbt tests do.

### Run it
```bash
make ingest          # ~5 s for all 11 sources; a second run resumes from data/state/
make ads-api         # optional: serve the mock API on :8008
```

---

## 3. dbt (`dbt/`) — phase 2

Bronze → staging (rename, cast, currency) → intermediate (reusable logic) →
marts (certified tables), one domain folder per layer.

### Read these files in this order
1. `dbt/dbt_project.yml` — layers, schemas, the `dag_id:` tags per domain, vars.
2. `dbt/profiles.yml` — one DuckDB file per target; `dev_defer` attaches prod read-only.
3. `dbt/macros/` — `sampling.sql`, `incremental_window.sql`, `marts_location.sql`,
   `ndcg.sql`, `generate_schema_name.sql`, `test_unique_combination.sql`.
4. `dbt/models/staging/_sources.yml` — bronze via `delta_scan`.
5. Staging: `stg_product__bookings.sql` (P5 currency fix), then the ads models.
6. Intermediate: `int_search_requests_scored.sql` (NDCG), `int_request_outcomes.sql`,
   `int_ad_spend_unioned.sql`, `int_paid_touches.sql`.
7. Marts, by domain: `fct_ranking_requests` (grain comment at the top),
   `fct_bookings` (incremental), `fct_attribution_last_touch`, `fct_ad_spend_daily`
   (P3), `dim_visitors`, `fct_retention_cohorts`, `fct_experiment_exposures`,
   `fct_experiment_visitor_outcomes`.
8. Tests: the YAML files next to each layer, `models/_unit_tests.yml`, `dbt/tests/`.

### What to notice
- dbt's NDCG matches the generator's Python NDCG to within 5e-7 on all 387,716
  requests (difference = rounding to 6 decimals).
- P3 shows up as `WARN 44` on the relationships test; the build still passes.
- P5: `fct_bookings` has `original_currency` and `fx_rate_to_eur` so every EUR
  amount can be traced back.
- Retention only counts visitors observed long enough (`d30_eligible_visitors`),
  so the newest cohorts are not falsely low.
- The experimentation domain has no staging: it reads the conversion mart,
  which becomes a cross-DAG sensor in phase 3.

### Run it
```bash
make dbt             # prod target, full data: seed + 26 models + tests (~15 s)
make warehouse-ui    # browse all schemas read-only in Harlequin (Ctrl+Q quits)
make dbt-dev         # 10% visitor sample in data/warehouse_dev.duckdb
make dbt-dev-defer   # only changed models; unchanged parents read from prod
uv run python scripts/draft_column_docs.py --dry-run   # undocumented columns
```

### Shortcuts taken in phase 2 (say these honestly)
- The mock Ads API has no auth, rate limits or GAQL; retries exist but the mock never fails.
- Ingestion is hand-written to show the mechanism; production would load Google/Meta Ads
  with an ingestion tool (Fivetran, Airbyte, dlt). One repo instead of several. See ADR 0010.
- One bad API row fails the whole batch; no quarantine table.
- `fct_ranking_requests` is rebuilt in full each run (external Parquet can't be
  incremental in dbt-duckdb); fine at 390k rows, not at GetYourGuide scale.
- Last-touch attribution uses sessions with a paid channel as "touches"; there
  are no ad-click IDs (gclid/fbclid) in the synthetic data.
- Staging and intermediate columns are not all described (only marts are
  required); `draft_column_docs.py` lists them. The live LLM call was not run.
- The `databricks` profile is documented in phase 7, not added yet.

---

## 4. Orchestration with Airflow 3 + Cosmos (`airflow/`) — phase 3

Seven DAGs, one schedule (daily 03:00 UTC), wired together by sensors that are
generated from the dbt graph instead of written by hand.

```
growth_acquisition_ingestion ──publish_*──┐
growth_conversion_ingestion  ──publish_*──┼──> growth_<domain>_transformations (x4)
growth_retention_ingestion   ──publish_*──┘        (sensors on publish_* and on other
                                                    domains' <model>_model_build tasks)
```

### Read these files in this order
1. `docker-compose.yml` and `airflow/Dockerfile`: what runs where, the two Python environments, and the same-path mount (ADR 0011).
2. `airflow/include/source_producers.yml` and `slos.yml`: the only hand-written wiring (which task publishes which bronze table, timeouts, deadlines).
3. `scripts/simplify_manifest.py` → `airflow/include/manifest/manifest_simplified.json`: the graph Airflow reads.
4. `airflow/plugins/flywheel/manifest.py`: pure Python answers to "what does this DAG own, which sources does it read, which other DAGs' models does it need?" (unit-tested on the host).
5. `airflow/plugins/flywheel/dbt_dag_extended.py`: Cosmos DbtDag plus sensors, maintenance, report, watcher, SLO.
6. `airflow/plugins/flywheel/tasks.py`, `alerts.py`, `slo.py`, `dbt_results.py`, `delta_maintenance.py`, `schedule.py`.
7. `airflow/dags/ingestion.py` and the four `airflow/dags/<domain>_transformations.py` (one DAG per file, a few lines each): all logic lives in the plugin.
8. Tests: `airflow/tests/test_flywheel_logic.py` (host) and `test_dag_integrity.py` (in the image).
9. `scripts/airflow_ops.py`: backfill, status and the P4 demo, driving Airflow's REST API.

### What to notice
- **No hand-written sensor.** Add a model that refs another domain's model, run `make dbt manifest`, and the sensor appears. `test_dag_integrity.py` fails if any cross-DAG ref or source has no sensor.
- **One task per model** (`dbt build --select <model>`: the model, then its tests), with the run's day as `--vars`. So a re-run of day D in Airflow does exactly what `make dbt-cli START=D` does by hand (LAB exercise 5).
- **The `duckdb_warehouse` pool (1 slot)** is the price of a single-file warehouse: dbt tasks from all DAGs take turns. On Databricks or Snowflake this pool would go away.
- **`publish_<connector>`** is an empty task, and it is the contract between ingestion and transformation.
- **`_batch_id` in bronze is the Airflow `run_id`**, so every bronze row says which run loaded it. In Airflow 3 a run_id carries the run time (D+1 03:00), not the data's day D.
- **WARN results alert without failing anything.** `report_dbt_results` reads the kept `run_results.json` and sends P3's WARN 44 to `logs/alerts.jsonl` (and to Slack if configured).
- **The watcher**: without it, a run whose model failed would end "success", because its last tasks (`all_done`) succeed.
- **P4 end to end**: the late files make the ingestion sensors wait (reschedule mode, no slot held), the transformation DAG waits on `publish_*`, nothing loads an empty day, and `check_slo` alerts when the run finishes past its deadline.

### Run it
```bash
make airflow-up          # build on first use; UI http://localhost:8080
make airflow-test        # DAG integrity tests inside the image
make airflow-backfill    # 7 DAGs x 7 days, prints a table of runs
make demo-late-data      # P4, about 5 minutes
make airflow-down
```

### Shortcuts taken in phase 3 (say these honestly)
- LocalExecutor on one machine, with no login on the UI: local only.
- DuckDB forces dbt tasks to run one at a time (pool). The schedule and sensors are realistic; the throughput is not.
- Each dbt task starts dbt and parses the project again. Cosmos's partial-parse cache helps; `ExecutionMode.WATCHER` or a warehouse with real concurrency would help more.
- The SLO check runs at the end of a run ("finished late"), not while it is still waiting. Airflow 3's Deadline Alerts or a watchdog DAG would catch "late right now".
- Tests with two parents run twice (dbt's eager indirect selection); alerts are deduplicated.
- Alerts are not grouped across tries or runs. With Slack configured, a flapping task posts once per failed try.
- Vacuum uses Delta's 7-day retention, so it removes nothing in a fresh project. That is correct behaviour, but it is not visible in a demo.
- It runs on a laptop. Closing the lid during a backfill stops Docker. When the laptop wakes, Airflow sees tasks that stopped sending heartbeats and fails them; this happened once while building this phase. Keep the lid open, or re-run with `make airflow-backfill`, which reprocesses failed and completed runs.

---

## 5. Experimentation (`experimentation/`) — phase 4

The question: did rank_v2 (variant B) improve ranking quality, bookings and revenue per visitor? The trap is P1. Visitors are randomized, but NDCG and `booked` are measured per search request, and a few visitors make hundreds of requests.

### Read these files in this order
1. `experimentation/spark.py`: the one SparkSession builder (event logs on, UTC, 8 shuffle partitions) and `spark_step`, which labels Spark stages with a Python file:line.
2. `experimentation/clustered_se.py`: OLS `y = b0 + b1·treatment` in two Spark aggregations. Naive SE = σ²(X'X)⁻¹. Clustered SE = bread · meat · bread, with the meat built from per-visitor residual sums, plus statsmodels' small-sample correction.
3. `experimentation/run.py` → `report.py`: three metrics, verdicts, the Delta results table and `docs/experiment_report.md`.
4. `experimentation/validate.py` and `experimentation/tests/test_clustered_se.py`: comparison with statsmodels.
5. `experimentation/jobs/bad_join_job.py` vs `fixed_join_job.py`: the P2 skewed join and its fix (ADR 0017).
6. `airflow/dags/experimentation_analysis.py`: the analysis as an Airflow DAG after the experimentation dbt DAG.

### What to notice
- **P1 in one table** (`docs/experiment_report.md`): NDCG@10 rises 0.79%. Naive p = 1.3e-33 says "ship". Clustered p = 0.13 says "not enough evidence": the clustered SE is 8.0× larger. The point estimate is identical; only the uncertainty changes.
- **Visitor-level revenue** has one row per visitor, so naive and clustered SEs match (1.0×). Clustering matters exactly when rows repeat within the randomization unit.
- **Nothing row-level reaches the driver.** Spark returns about ten numbers, and the 2×2 algebra runs in numpy.
- **Validation:** the estimator matches statsmodels to about 1e-12 relative difference. The spec asks for 1e-6.
- **Same config, different code:** both join jobs disable broadcast and AQE. The fix is in the code (pre-aggregate, then broadcast), so the comparison is fair.

### Run it
```bash
make experiment            # ~15 s: results table + docs/experiment_report.md
make experiment-validate   # PySpark vs statsmodels on a 3,000-visitor sample
make spark-jobs            # bad vs fixed join, event logs in data/spark-events/
```

### Shortcuts taken in phase 4 (say these honestly)
- p-values and CIs use the normal approximation (as statsmodels does for cluster SEs). With 21k clusters, t vs z makes no difference.
- No covariates (CUPED), no multiple-testing correction across the 3 metrics, no sequential testing.
- Results are written with delta-rs from the driver (3 rows), not with Delta-Spark.
- Measured times (one laptop run): bad join 18.7 s, fixed join 6.0 s, including Spark startup. Data is small, so the absolute gap is small; the skew is what the event log shows.
- The Airflow analysis DAG reruns the whole experiment every day. Fine for one experiment; a real platform would run per experiment, on its own schedule.

---

## 6. Conversational analytics (`semantic/`) — phase 5

### Read these files in this order
1. `semantic/metrics.yml`: 15 certified metrics (owner, domain, model, expression, time, dimensions, filters). Ratios are `numerator / denominator`.
2. `semantic/query_builder.py`: metric query → SQL → rows. This is the only path to numbers.
3. `semantic/tiers.py`: GREEN / YELLOW / RED as a rule over explicit facts.
4. `semantic/agents/*.yml`: router + 4 domain agents (versioned prompts, allowed metrics, examples, edge cases).
5. `semantic/tools.py`: the 4 tools and the "is this number backed by a query?" check.
6. `semantic/agent.py`: privacy guard → router → domain agents → merged answer and tier.
7. `semantic/benchmark.yaml` and `semantic/evaluate.py`; tests in `semantic/tests/`.

### What to notice
- **The LLM never writes SQL.** It picks a metric, a period, dimensions and filters. `query_builder` refuses anything not in `metrics.yml`, and filter values are bound parameters.
- **Numbers are checked after the fact.** Every value in `submit_answer` cites a `query_id`; a value that is not in that query's rows is withheld and the answer becomes RED. `test_agent_number_not_in_any_query_result_is_withheld` shows it with a scripted fake model.
- **The tier is not the model's opinion.** The model reports facts (domains, question kind, absolute period, covered), and `TierFacts.tier()` decides.
- **Relative dates are reproducible:** "today" is fixed at 2026-11-30, so "last month" is October 2026 in every run.
- **Expected benchmark numbers are computed, never typed:** `evaluate.py` runs the expected queries through `query_builder`.

### Run it
```bash
make metric M=roas START=2026-11-01 END=2026-11-30 DIM=platform   # no LLM
make benchmark                                                     # deterministic checks (+ agents with a key)
make ask Q="What was ROAS for Meta Ads last month?"               # needs ANTHROPIC_API_KEY
```

### Shortcuts taken in phase 5 (say these honestly)
- **LLM benchmark:** run 1: 35/40 = 88% (all misses were over-cautious RED, never a wrong number); after fixing the agent instructions, run 2: 39/40 = 98% (`claude-opus-5-5`, ~US$ 1.50 per run). The last miss (g16) is fixed and covered by a scripted-model test, not yet re-measured with the LLM. The answers are logged in `logs/benchmark_answers.jsonl` to debug misses.
- `metrics.yml` is a small, homemade semantic layer. Production would use dbt's Semantic Layer (MetricFlow) or warehouse semantic views (Snowflake semantic views, Databricks metric views).
- The privacy guard is a regex plus the router's judgement, not a data classification policy.
- No conversation memory: one question, one answer. No Streamlit UI.
- The router is an LLM call; a keyword router would be cheaper for most questions.

---

## 7. Spark debugger (`agents/spark_debugger/` + `.claude/skills/spark-debugger/`) — phase 6

### Read these files in this order
1. `agents/spark_debugger/profile_eventlog.py`: event log → profile JSON (per stage: tasks, median/p95/max, shuffle, spill, GC, call site; config; plan operators).
2. `agents/spark_debugger/thresholds.yml` → `diagnose.py`: the decision tree in code. Infrastructure first, then execution, then code; stop at the first cause.
3. `.claude/skills/spark-debugger/SKILL.md`: the same tree for Claude Code, plus source mapping and the output format (diagnosis, evidence, diff, expected effect).
4. `agents/spark_debugger/bad_jobs/*.py`: four broken jobs with a `KNOWN_CAUSE`.
5. `eval_debugger.py` and `tests/test_profiler_rules.py` (hand-built event logs, no Spark).

### What to notice
- **Call sites point at Python lines** (`write request supply at skewed_join.py:23`) because jobs wrap actions in `spark_step`. Without it, PySpark stages are named after Java frames.
- **Order matters.** With 1 shuffle partition on 4 cores, the spill or slowness is a symptom: the infrastructure rule fires first. `test_infrastructure_is_checked_before_execution` pins that.
- **Evidence is numbers.** For the skewed join, one task ran 46× the median task.
- **The skill adds what rules can't do:** read the code at the call site, walk back from the action to the transformation, and propose a diff.

### Run it
```bash
make eval-debugger                       # runs the 4 bad jobs (~1.5 min), expects 4/4
make debug-spark LOG=bad_skewed_join     # profile + diagnosis of one app's newest log
```
Then in Claude Code: *"use the spark-debugger skill on bad_skewed_join and agents/spark_debugger/bad_jobs/skewed_join.py"*.

### Shortcuts taken in phase 6 (say these honestly)
- Only the rule-based pre-diagnosis is evaluated automatically (4/4). The skill's diffs and explanations are reviewed by hand (ADR 0019).
- Local mode: one executor (the driver), 4 cores. There are no executor-loss, network or dynamic-allocation problems to find.
- The jobs multiply rows (`crossJoin(range(N))`) to make problems measurable on small data.

---

## 8. CI and the whole project — phase 7

- `.github/workflows/ci.yml` has three jobs:
  - lint + `make ci`: generate, ingest, dbt on the 10% sampled `ci` target (the dbt check) and on full data (about 20 s), pytest, offline benchmark checks, statsmodels validation, debugger eval;
  - the DAG integrity tests inside the Airflow image;
  - the LLM benchmark, only when the `ANTHROPIC_API_KEY` secret exists.
- `make ci` runs the same steps locally. The workflow itself has not run on GitHub yet: the project is not a git repository.
- **Fresh-clone check** (a copy without `data/`, `.venv` or dbt artifacts):
  - the quickstart `setup → generate → ingest → dbt → test → experiment → benchmark → eval-debugger` took 239 s;
  - then `make ci` took 206 s and passed.
- **The fresh run caught two real problems, both fixed:**
  - On the 10% sample, the skewed join is too small to show skew. That is why CI also builds full data for the Spark steps.
  - The agent's "is this number backed?" check rejected honest rounding of small values (ROAS 0.905 → 0.9). It now accepts rounding to 2+ decimals or 3+ significant digits, with a test that wrong numbers are still rejected.
- A 10-minute demo script and a Q&A file are kept locally (git-ignored).

## 9. Databricks as a second engine (`dbx/`, `semantic/databricks/`, `databricks.yml`) — phase 8

Same repository, a second engine chosen by configuration (ADR 0020). `FLYWHEEL_ENGINE=databricks` switches the Python code; the dbt targets `databricks`, `databricks_dev` and `databricks_sp` switch dbt. DuckDB stays the default.

- **Workspace found:** a serverless-only workspace on AWS eu-central-1, `compute_mode: SERVERLESS` (no classic clusters). Host `https://<your-workspace>.cloud.databricks.com`.
- **`dbx/`** holds the shared pieces:
  - `config.py`: names (catalog `flywheel`; schemas raw, bronze, semantic, experiments; Volume `landing`);
  - `client.py`: SQL through the Statement Execution API with named parameters, plus Volume uploads;
  - `setup.py`: creates the warehouse, catalog, schemas and Volume, and is idempotent;
  - `env.py`: host and HTTP path for dbt, no secrets.
- **Ingestion:** `ingestion/bronze.py` has two new lines per function, which hand the batch to `ingestion/databricks_bronze.py` on Databricks. The batch is uploaded to the Volume, then loaded:
  - first load: `CREATE TABLE ... CLUSTER BY (date)`;
  - reload: `INSERT ... REPLACE WHERE <window>`;
  - empty day: `DELETE`;
  - snapshot: `CREATE OR REPLACE`.
  State is per engine (`data/state_databricks/`), so a local load never marks Databricks as loaded.
- **dbt:**
  - sources gained `schema: bronze` + `identifier`, which dbt-duckdb ignores because `external_location` wins;
  - `macros/cross_engine.sql` and `macros/ndcg.sql` dispatch per adapter;
  - five models were rewritten into SQL both engines accept;
  - the Spark marts are tables on Databricks.
  The local `make dbt` still gives PASS=136 WARN=1 (the P3 44 orphans).
- **Semantic layer:**
  - `semantic/databricks/metric_views/mv_*.yml` defines seven UC metric views whose measures carry the certified metric names;
  - `backend.py` compiles a `MetricQuery` into `MEASURE()` SQL;
  - `query_builder.run()` dispatches to it, so the agents, tools, tiers and benchmark do not change;
  - `deploy.py` creates the views, and `parity.py` compares both engines.
- **Jobs:** `databricks.yml` is an Asset Bundle with one job: `dbt_build` on the SQL warehouse → `analyse_rank_v2` on serverless. `experimentation/spark.py` reads UC tables when `DATABRICKS_RUNTIME_VERSION` is set, and `run.py` writes `flywheel.experiments.fct_experiment_results` with `replaceWhere`.
- **Airflow:** set `FLYWHEEL_DBT_TARGET=databricks_sp` in `.env`. Cosmos then uses that target, the default pool replaces the DuckDB pool, and Delta maintenance is skipped (predictive optimization).
- **Tests added (12):**
  - `dbx/tests/test_sql_dialects.py`: Databricks macros on local Spark SQL vs DuckDB, NDCG equal to 1e-9;
  - `semantic/tests/test_databricks_backend.py`: one home view per metric, `MEASURE()` with bound parameters, and an emulator that runs the views' YAML on DuckDB and matches `query_builder` on every benchmark query;
  - `dbx/tests/test_databricks_bronze.py`: the bronze SQL with a fake client.
- **Shortcuts taken:**
  - dbt unit tests are not run on Databricks (DuckDB fixtures);
  - M6 stays local, because serverless has no event logs and broadcast/AQE cannot be disabled;
  - ingestion is pushed from the laptop instead of Auto Loader;
  - `metrics.yml` and the metric views are two hand-written definitions, kept equal by tests.
- **First CLI login problem:** the first login saved the account console host in the profile `flywheel`, and the CLI refused to point that profile at the workspace. The workspace now has its own profile, `flywheel-ws`.
- **Results on the workspace (2026-12-26), all from real runs:**
  - bronze: 11 tables in 57.2 s, row counts identical to local (11/11); a day reload kept 19,280 unique bookings;
  - dbt: PASS=133 WARN=1 (P3, 44) ERROR=0 in 58.5 s;
  - 7 metric views deployed;
  - parity: 33 queries, 0 differences (rtol 1e-9);
  - bundle job: 2 min 25 s, same experiment verdicts as locally (NDCG SE ratio 8.01).
  Everything passed on the first run on the workspace, because the offline tests had already caught the dialect problems.
- **A bug caught by the dialect test before any cloud run:** my first test harness reported NDCG 9.39 instead of 1.0. The macro was right; the harness turned dbt's `return()` into an exception that escaped the inner `dcg` call. Lesson: test the test, here by asserting known values (1.0, 0.0, 0.430677).
- **Another catch, made while reading the types:** `AVG(CASE WHEN booked THEN 1.0 ...)` is a DECIMAL average in Spark, rounded to 5 decimal places, while DuckDB returns a double. The metric view casts to DOUBLE, or parity would fail by about 1e-5.

## 10. Fix found while explaining the P4 day (2026-12-27)

- **The bug:** every sensor starts at 03:00, so their timeouts form a chain. The cross-DAG sensors waited 480 min (until 11:00), the exact minute the P4 files land. On a real P4 day, the acquisition models (attribution, paid touches), retention and experimentation would have failed at 11:00 and needed a manual clear.
- **The cause of the miss:** `make demo-late-data` compresses time (a 2-minute SLO), so the 8-hour edge never showed.
- **The fix (`airflow/include/source_producers.yml`):**
  - sources with a landing file now wait 660 min (600 for the file + 60 to load and publish it). The CRM source used the default 240 min, shorter than its own 600-minute file wait;
  - cross-DAG sensors now wait 720 min (660 + 60 to build).
- **The test:** `airflow/tests/test_flywheel_logic.py::test_each_wait_outlasts_the_one_before_it` pins the rule "each wait outlasts the previous one plus a margin". It fails with the old 480.
- **Not run:** the DAG integrity tests inside the Airflow image (`make airflow-test`), because Docker was not running.

## 11. Genie domain agents instead of a custom app (2026-12-27, ADR 0021)

- **Why:** GetYourGuide's users ask Genie One, which routes to certified domain Genie agents. They use no custom app, so the "Ask Flywheel" Databricks App was removed before it was ever deployed.
- **What:** `semantic/databricks/genie.py` (`make dbx-genie`) creates 4 agents: Flywheel Acquisition, Conversion, Retention and Experimentation.
  - Each agent's metric views are derived from `metrics.yml`: each metric's domain, then its home view.
  - Each agent's benchmark comes from `semantic/benchmark.yaml`: the single-domain items with one expected query. The answer SQL is generated from the view.
  - The Experimentation agent had only 3 such items, so it has 2 extra questions in the same `expect` format.
- **Eval:** `semantic/databricks/genie_eval.py` (`make dbx-genie-eval`) runs Genie's own benchmark evaluation, then asks the RED questions and passes them when Genie runs no SQL. Real run: 8/8, 10/10, 5/5, 5/5; refusals 21/21; 446 s (`docs/genie_eval_results.md`). A first run of Experimentation alone scored 4/5.
- **Layers:** the agents only read `flywheel.semantic.mv_*`. Definitions live in the metric views; agents add only language. This is checked by `semantic/tests/test_genie_agents.py` (6 tests, offline).
- **Shortcuts:**
  - confidence labels come from agent instructions, not from the rule in `semantic/tiers.py`;
  - the eval is not in CI (it needs the workspace);
  - Slack was set up by the owner afterwards. Tested by the owner on 2026-12-27: in Slack, "Qual foi o ROAS por plataforma em novembro de 2026?" (asked in Portuguese) answered google_ads 3.43 and meta_ads 1.92, the same numbers as SQL and the Genie eval. It came from the first all-in-one space "Growth" (the answer cites it and has no "Confidence:" line), so the Slack app points at Growth, not yet at Genie One or the 4 domain agents. It was one question, not a benchmark;
  - the empty secret scope `flywheel` and the old "Growth" space are still in the workspace.
- **Tests:** `uv run pytest` = 107 passed, 1 skipped (DAG integrity, needs Docker).
