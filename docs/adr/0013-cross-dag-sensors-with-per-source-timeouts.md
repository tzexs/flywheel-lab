# 0013 — Cross-DAG sensors generated from the manifest, with per-source timeouts

**Status:** accepted (phase 3)

## Context
The DAGs depend on each other:
- the transformation DAGs need the bronze tables loaded by the ingestion DAGs;
- some models read models owned by another domain's DAG. For example, `fct_attribution_last_touch` (acquisition) needs `fct_bookings` (conversion), and retention needs conversion's sessions.

Writing these sensors by hand drifts from the dbt graph. The GetYourGuide article also mentions a limitation: a single sensor configuration for every source.

## Decision
- **Sensors are derived, never hand-written.** `DbtDagExtended` reads the simplified manifest and adds:
  - for each source a DAG's models read, an `ExternalTaskSensor` on that source's `publish_<connector>` task in its ingestion DAG. The mapping lives in `airflow/include/source_producers.yml`;
  - for each model or seed owned by another DAG, an `ExternalTaskSensor` on that node's `<name>_<resource_type>_build` (e.g. `fct_bookings_model_build`) task.
- **Deduplicated.** There is one sensor per upstream task, placed upstream of every local model that needs it. Acquisition, for example, has one sensor on `fct_bookings_model_build`, even though several of its models need it.
- **`mode="reschedule"`.** A waiting sensor frees its worker slot between checks, which matters when the P4 files are hours late.
- **Timeouts per source.** `source_producers.yml` has a default, and each source can override it. In this project:
  - the product files, which can land at 11:00 (P4), get 10 hours;
  - the ads APIs, which are either up or failing, get 2 hours;
  - cross-DAG refs have their own default.

  This is the fix for the single-config limitation.
- **Ingestion DAGs end with `publish_<connector>`.** This empty task means "source ready for ds". Consumers depend on that stable name, not on how loading is done.
- **Fail fast on upstream failure.** `failed_states=["failed", "upstream_failed", "skipped"]`: a sensor whose upstream failed fails at once, instead of waiting until its timeout.

## Alternatives considered
- *Airflow Assets (data-aware scheduling)*: elegant, but runs are then triggered by events instead of by date. Matching "day D in DAG A" to "day D in DAG B" is exactly what `ExternalTaskSensor` does through the logical date.
- *One big DAG*: no sensors needed, but domains could no longer be owned, scheduled or re-run separately.

## Consequences
- All DAGs must share the same schedule, because sensors match on the logical date.
- `test_dag_integrity.py` checks that every cross-DAG ref and every source read has a sensor on an existing task.
