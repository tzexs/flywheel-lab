# 0012 — DbtDagExtended: Cosmos from a simplified manifest, one task per model, a DuckDB pool

**Status:** accepted (phase 3)

## Context
dbt models are tagged `dag_id:growth_<domain>_transformations`, and each tag must become an Airflow DAG with one task per model.
This follows the GetYourGuide pattern described in the spec: a DbtDag subclass driven by a manifest.

Three things had to be decided:
- how Cosmos learns the graph;
- what one task runs;
- how tasks share a single-writer database.

## Decision
- **Cosmos `LoadMode.DBT_MANIFEST`, from a simplified manifest.** `scripts/simplify_manifest.py` turns dbt's ~1 MB `target/manifest.json` into a ~100 KB file, `airflow/include/manifest/manifest_simplified.json`. It is sorted and has no timestamps, and it keeps only the fields that two readers need:
  - Cosmos: `resource_type`, `depends_on`, `tags`, `config`, `original_file_path`, `fqn`, `package_name`. These were checked in Cosmos 1.15.1's `_build_dbt_node_from_manifest_resource`.
  - `DbtDagExtended`: names, tags and source names.

  The file is checked in. Parsing DAGs therefore never runs dbt, and a stale file fails `make airflow-up` and the integrity tests.
- **`TestBehavior.BUILD`: one task per model or seed, named `<name>_<resource_type>_build` (e.g. `fct_bookings_model_build`).** It runs `dbt build --select <node>`, which builds the model and then its tests.
  - This means half as many dbt invocations as AFTER_EACH (separate run and test tasks), and every invocation pays dbt's startup cost.
  - It also gives sensors a single, stable task to wait on.
  - A test with severity ERROR fails the task, and its downstream tasks are skipped, exactly like `dbt build`.
- **Window vars.** Every dbt task gets `--vars {start_date: ds, end_date: ds}`. The incremental models rebuild exactly the run's day, as in `make dbt-cli START=…`.
- **A `duckdb_warehouse` pool with one slot.** DuckDB allows one writer per file, so every dbt task, in every DAG, takes that slot. Parallel tasks would fail with "Could not set lock". The cost is that dbt work is serial across DAGs, which is fine at this size. On Databricks or Snowflake you would drop the pool and use the warehouse's own concurrency.
- **Equal priority for every dbt task** (`priority_weight=1`, `weight_rule="absolute"`). With one pool slot, Airflow serves queued tasks by priority and then by logical date. The default weight counts a task's downstream tasks. During the first backfill this let conversion's staging models keep jumping the queue, and the experimentation DAG waited behind them for most of the backfill. With equal weights, the oldest day goes first, across all DAGs.
- **One DAG per file** (`airflow/dags/<domain>_transformations.py`). When a task starts, Airflow 3 parses that task's DAG file again, and building one Cosmos DAG takes seconds. In the first version all four DAGs lived in one file, so every task built all four. Once, after the laptop woke from sleep, that hit the 30 s import timeout. The import timeout is now 120 s, as a margin.
- **run_results.json is kept.** Cosmos runs dbt in a temporary copy of the project, so `target/run_results.json` would disappear. A Cosmos `callback` copies it to `logs/dbt_runs/<dag>/<run>/<task>.json`. Cosmos calls it before raising on a failed dbt command, so failed runs are kept too.

## Alternatives considered
- *`LoadMode.DBT_LS`*: always fresh, but it runs `dbt ls` while DAGs are parsed (slow, and dbt must be importable by the dag-processor).
- *`TestBehavior.AFTER_EACH`*: shows tests as separate tasks, but needs twice the dbt startups.
- *One task for the whole DAG (`dbt build --select tag:…`)*: fastest, but Airflow would not know which model failed, and retries would redo everything.

## Consequences
- **A test with two parents runs in both parents' tasks.** A relationships test is an example. dbt's default indirect selection (`eager`) picks a test as soon as any of its parents is selected, so the P3 orphan test runs with both `dim_campaigns` and `fct_ad_spend_daily`. We keep `eager` and deduplicate alerts per test in `report_dbt_results`.
  - `--indirect-selection buildable` would avoid the double run.
  - But it would silently drop tests whose parents are not ancestors of each other. `assert_request_revenue_reconciles_with_bookings` (fct_ranking_requests and fct_bookings) would never run.
- After changing models, run `make dbt` and then `make manifest`, and commit the new simplified manifest.
- Each dbt task re-parses the project, which costs a few seconds per task. A real project would use Cosmos's partial-parse cache or `ExecutionMode.WATCHER`.
