# 0014 — Delta maintenance as its own task, after dbt, never failing a build

**Status:** accepted (phase 3)

## Context
Every load adds files to the bronze Delta tables, and every re-run marks older files as removed. LAB exercise 3 shows the result: 3 files where one is live.

Without maintenance, tables collect:
- small files, which make reads slower;
- dead files, which waste storage.

## Decision
- **`DeltaMaintenanceOperator`.** It runs these delta-rs calls on each bronze table:
  - `optimize.compact()`: rewrites small files into bigger ones;
  - `vacuum(retention_hours=168)`: deletes files that are unreferenced and older than 7 days, which is Delta's default.
- **Placement.** It is the task `maintain_bronze_tables` in each transformation DAG:
  - it runs after that DAG's dbt tasks, on the bronze tables those models read;
  - it uses `trigger_rule=all_done` and `retries=2`.
- **It never decides the run's outcome.** A failure sends an alert (on_failure_callback). The watcher, which marks the run failed, ignores this task. Models that built fine stay fine.

## Alternatives considered
- *Inside dbt (post-hooks)*: this mixes storage housekeeping with transformation logic, and a vacuum error would fail a model.
- *A separate weekly maintenance DAG*: a common choice at scale. It was rejected here because this project's spec places maintenance after each DAG's dbt tasks, which also shows the "read, then compact what you read" pattern.
- *Vacuum with 0 hours retention*: it would make the effect visible in a demo, but it breaks readers of older versions (time travel, a query already running). Never do this in production.

## Consequences
- With 7-day retention, vacuum removes nothing in a fresh demo, because every file is younger than that. Compaction does show its effect after re-runs.
- Compaction rewrites files and creates new Delta versions. `DESCRIBE HISTORY` (or `DeltaTable.history()`) shows them as OPTIMIZE operations.
