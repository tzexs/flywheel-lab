# 0011 — Airflow 3 in Docker: versions, two Python environments, same-path mount, schedule

**Status:** accepted (phase 3)

## Context
Phase 3 orchestrates ingestion and dbt with Airflow and Cosmos on a laptop. Four
things had to be decided: which versions, how dbt and the project code run next to
Airflow, how files are shared with the host, and what a "daily run" means.

## Decision
- **Versions.** We use `apache/airflow:3.3.2-python3.11` with `astronomer-cosmos==1.15.1`.
  - Airflow 2 reached end of life in 2026.
  - 3.3.2 is a patch release from September 2026. We preferred it over 3.4.x, which came out a month before this phase.
  - Python 3.11 matches the host.
- **Compose, trimmed.** The setup is adapted from Airflow's official compose file:
  - `LocalExecutor` with Postgres; Celery and Redis are not needed for one machine;
  - the services are the api-server, scheduler and dag-processor;
  - there is no login (`SimpleAuthManager`, everyone is admin), so the UI must only be reachable from localhost;
  - the UI binds to `127.0.0.1:8080`.
- **Two Python environments in the image.**
  - *Airflow's environment* runs the DAG files and the `flywheel` plugin. Cosmos, `deltalake` and `pytest` are added to it.
  - *`/opt/flywheel-venv`* holds the project's exact pins from `uv.lock`. `make airflow-build` exports them with `uv export --frozen`. dbt and `python -m ingestion` run there as subprocesses.

  Airflow 3 pins its own fastapi, pydantic and sqlalchemy. Mixing them with the project's pins is how upgrades break. ADR 0010 gives the same reason for keeping ingestion and orchestration apart in production.
- **Same absolute path inside and outside.**
  - The repo is mounted at `${FLYWHEEL_HOME}:${FLYWHEEL_HOME}`, and `FLYWHEEL_DATA_DIR` is the same path on both sides.
  - dbt writes absolute paths into DuckDB views (`delta_scan('/…/data/lake/bronze/…')`). A view built by Airflow therefore works from `make sql` on the host, and the other way round.
  - The usual `/opt/airflow/…` mount would have broken every view built on the other side.
- **Secrets are generated, not committed.** `make airflow-up` writes `airflow/.env` (git-ignored) with:
  - a random Fernet key;
  - a JWT secret, which all Airflow 3 components need to share.

  `SLACK_WEBHOOK_URL` comes from the optional root `.env`.
- **Schedule.** Every DAG runs daily at 03:00 UTC with a `CronDataIntervalTimetable`. That is the hour the landing manifest says the run starts.
  - The run for business day D covers [D 03:00, D+1 03:00) and executes at D+1 03:00, so `{{ ds }}` = D.
  - Airflow 3 turns a plain cron string into a `CronTriggerTimetable` instead, with no interval and ds = the run day. Every task would then need "yesterday" arithmetic.
  - `start_date` and `end_date` come from `generator/config.yaml`, and `catchup=False`. The scheduler never invents runs for days without data, and history is loaded with explicit backfills.
  - `max_active_runs=1`: days run in order, so incremental windows never overlap.

## Alternatives considered
- *Astro CLI*: less YAML, but one more tool to install and explain, and it hides the compose file the interview may ask about.
- *One environment, with dbt installed next to Airflow*: simpler image, but pin conflicts were visible right away (fastapi).
- *Cosmos `ExecutionMode.VIRTUALENV`*: creates a virtualenv per task at runtime. That is slower, and it needs network access during runs.

## Consequences
- The image is large (4.8 GB measured), and the first build takes a few minutes.
- The repo path must not contain characters Docker Compose can't mount. Paths with spaces were not tested.
- DuckDB (`warehouse.duckdb`) is shared by the host and the containers. Don't run `make dbt` while Airflow runs dbt. The `duckdb_warehouse` pool (ADR 0012) only serializes Airflow's own tasks.
