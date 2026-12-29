# Architecture

The README has the diagram. This page lists the boundaries between modules: each is a file or table contract, so the modules can be split into separate repos or services later (ADR 0010).

| From → to | Contract | Where |
|---|---|---|
| generator → ingestion | daily Parquet files `data/landing/<source>/date=<D>/`, `_arrivals.json`, the mock Ads API JSON | `generator/writer.py`, ADR 0003 |
| ingestion → dbt | Delta tables `data/lake/bronze/<table>` with `_batch_id`, `_loaded_at`; one source × day replaced per load | `ingestion/`, ADR 0006 |
| dbt → Airflow | `airflow/include/manifest/manifest_simplified.json` (`make manifest`) and `dag_id:` tags | ADR 0012 |
| ingestion DAGs → transformation DAGs | the empty `publish_<connector>` tasks, mapped in `airflow/include/source_producers.yml` | ADR 0013 |
| dbt → Spark (M4, M6) | Parquet marts `data/lake/marts/<model>.parquet` (`materialized='external'`) | `dbt/macros/marts_location.sql` |
| dbt → agents (M5) | `marts.*` tables in `data/warehouse.duckdb`, read only through `semantic/metrics.yml` | ADR 0018 |
| M4 → readers | Delta `data/lake/experiments/fct_experiment_results` + `docs/experiment_report.md` | ADR 0016 |
| Spark jobs → M6 | event logs `data/spark-events/<app id>`, stage names from `spark_step` | ADR 0019 |
| everything → people | `logs/alerts.jsonl` (+ Slack if `SLACK_WEBHOOK_URL`) | ADR 0015 |

One process writes the DuckDB file at a time. Airflow's `duckdb_warehouse` pool enforces that for dbt tasks. Readers (agents, Harlequin, `make sql`) open the file read-only.
