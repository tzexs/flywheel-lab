# 0006 — Connector interface and idempotent Delta bronze loads

**Status:** accepted (phase 2)

## Context
Eleven sources (4 ads endpoints, 6 product files, 1 CRM file) must load into
Delta bronze incrementally by date, safely re-runnable by Airflow for any data
interval, with state per connector.

## Decision
- **One interface**: `Connector.extract(start_date, end_date, state) -> pa.Table`.
  "Records" are returned as an Arrow table (a typed batch of records): API
  connectors validate each row with pydantic first, file loaders read Parquet.
  Converting 390k search requests to Python dicts would be slow and pointless.
- **The load logic lives once**, in `Connector.run()`: pick the window, extract,
  add `_loaded_at` / `_source` / `_batch_id`, write, save state to
  `data/state/<connector>.json`.
- **Two ways to choose the window.** Without explicit dates, resume after
  `last_loaded_date` (CLI default). With explicit dates (Airflow data interval,
  backfill), load exactly that range, ignoring state, and keep the max date in state.
- **Idempotent writes**: a date-incremental load *replaces* its date range in
  one Delta commit (`write_deltalake(mode="overwrite", predicate=...)`, the
  delta-rs equivalent of `replaceWhere`), partitioned by the business date.
  Re-running a day never duplicates rows (tested). Snapshots (campaigns,
  activities) are full overwrites.
- **Strict validation**: one bad API row fails the batch. A missing landing file
  raises `MissingLandingFile` instead of loading a partial day (P4).
- Bronze keeps the source's field names (`metrics_cost_micros`, `spend`);
  renaming and units are dbt staging's job.

## Alternatives considered
- *Append + dedupe downstream*: simpler writes, but every consumer pays for it
  and a re-run silently doubles data until the dedupe runs.
- *Quarantine bad rows*: better for production (see Limitations), but more
  machinery than this project needs; failing loudly is easier to reason about.
- *Spark for ingestion*: needs a JVM for a job delta-rs does in seconds.

## Consequences
- Many small daily commits produce small files: that is what the Delta
  maintenance task in phase 3 (`optimize.compact()` + `vacuum()`) is for.
