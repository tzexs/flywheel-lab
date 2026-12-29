# 0007 — dbt project design (dbt-duckdb)

**Status:** accepted (phase 2)

## Context
dbt is the core of the stack. The project should mirror the patterns in the
GetYourGuide dbt article (domain ownership, sampling in dev, deferral to prod)
while running on a laptop with DuckDB.

## Decision
- **Layers × domains**: `models/{staging,intermediate,marts}/{domain}/`. Every
  model inherits the tag `dag_id:growth_<domain>_transformations` from
  `dbt_project.yml`; phase 3 renders one Airflow DAG per tag. Cross-domain refs
  (e.g. experimentation reads `fct_ranking_requests`) become cross-DAG sensors.
- **Bronze as sources** via dbt-duckdb `external_location: delta_scan(...)`.
- **Targets = separate DuckDB files** (`prod`, `dev`, `ci`, `dev_defer`), so
  schemas need no target prefix (`generate_schema_name` uses the custom name).
- **Sampling** (`sampled_source` / `sampled_ref`): non-prod targets keep visitors
  with `hash(visitor_id) % 100 < sample_pct`. Same key everywhere, so joins stay
  consistent (all relationship tests pass on the 10% sample). Off in prod,
  disabled with `--vars '{sampling_enabled: false}'`.
- **Deferral**: `make dbt` saves the prod manifest to `dbt/state/prod/`.
  `make dbt-dev-defer` builds `state:modified+` in dev and reads unchanged
  parents from prod (attached read-only in the `dev_defer` profile), using
  `--favor-state` so prod wins even if stale dev copies exist.
- **External Parquet marts** for Spark (`fct_ranking_requests`,
  `fct_experiment_exposures`, `fct_experiment_visitor_outcomes`, `dim_activities`),
  with `marts_location()` choosing the folder per target (the `location_root` idea).
- **Incremental models** (`fct_bookings`, `fct_ad_spend_daily`) use
  `delete+insert` and `incremental_window()`: `start_date`/`end_date` vars from
  Airflow, or a `lookback_days` window when none are given. No hardcoded dates.
- **UTC everywhere**: the profile sets DuckDB `TimeZone=UTC`; otherwise
  `cast(timestamptz as date)` uses the laptop's time zone. A unit test covers a
  23:30 UTC booking.
- **DuckDB pinned to 2.0.0**: 2.0.1 has no `delta` extension build for Intel Macs.
- No dbt packages (no network at build time); a 6-line `unique_combination` test
  replaces `dbt_utils`.

## Alternatives considered
- *Schema-per-target in one file*: works, but DuckDB's single-writer lock would
  make dev and prod runs block each other.
- *Reading bronze through a Python plugin*: avoids the extension, but adds a
  layer to explain; `delta_scan` is plain SQL.

## Consequences
- External marts write Parquet with absolute paths from `FLYWHEEL_DATA_DIR`;
  Airflow in Docker must set it to the mounted path (phase 3).
- DuckDB cannot create folders, so `make dbt` creates `data/lake/marts/` first.
