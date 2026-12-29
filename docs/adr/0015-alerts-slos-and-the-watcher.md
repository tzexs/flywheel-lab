# 0015 — Alerts, SLOs and the watcher task

**Status:** accepted (phase 3)

## Context
Someone has to be told when:
- a task fails;
- a dbt test warns or fails;
- data is late.

Airflow 3 removed the old `sla` / `sla_miss_callback` feature. A WARN from dbt never fails a task, so it would go unnoticed (P3's 44 orphan rows).

## Decision
- **One alert function, two sinks.** `flywheel.alerts.send_alert` always appends a JSON line to `logs/alerts.jsonl`. When `SLACK_WEBHOOK_URL` is set, it also posts to Slack.
  - The file makes the demo and the tests work offline.
  - A Slack error is logged, never raised.
- **Where alerts come from:**
  - `on_failure_callback` on every task (`task_failed`), which includes sensor timeouts;
  - `report_dbt_results` (all_done), which reads every dbt task's kept `run_results.json` and alerts on `warn` (`dbt_test_warn`) as well as `fail` and `error` (`dbt_test_error`);
  - `check_slo` (all_done), the last task, which compares "now" with the DAG's deadline from `airflow/include/slos.yml` (`slo_miss`).
- **SLO rules:**
  - scheduled runs: deadline = scheduled time + N minutes;
  - manual runs: deadline = run start + N minutes, and `{"slo_minutes": N}` in the run conf overrides N. The P4 demo uses 2 minutes;
  - backfills: not checked, because re-running last month is late by definition.
- **Watcher.** A task with `trigger_rule=one_failed`, downstream of the sensors and work tasks, that fails when it runs. Without it, a run whose model failed would end "success", because its last tasks (`check_slo`, `report_dbt_results`) run on all_done and succeed.

## Alternatives considered
- *Airflow 3.1+ Deadline Alerts*: the new built-in replacement for SLAs. It is closer to the platform, but newer, and it hides the rule a reviewer would want to read. A 30-line task that is unit-tested is easier to explain.
- *dbt tests with `error` severity everywhere*: noisy builds. WARN plus an alert keeps the pipeline running and still tells a person (ADR 0008).

## Consequences
- The SLO check runs at the end of the run, so it says "the run finished late", not "the run is late right now". Catching lateness while a sensor is still waiting would need a separate watchdog, or Deadline Alerts.
- Alerts are not deduplicated: a retried and failed task alerts once per failed try.
