"""DeltaMaintenanceOperator: compact small files and remove dead ones in bronze tables.

Why it exists: every daily load (and every re-run, see docs/LAB.md exercise 3) adds a
Parquet file per partition and marks the old one as removed. Over time a table has
many small files (slower reads) and dead files (wasted storage).

- optimize.compact(): rewrites many small files of a partition into fewer bigger ones.
- vacuum(): deletes files the Delta log no longer references, once they are older than
  the retention period (7 days). Readers of older versions (time travel, a query that
  started before the last commit) keep working for that long.

It runs after the dbt tasks of a transformation DAG, on the bronze tables that DAG read,
as its own task with its own retries: a maintenance failure is reported, but it never
fails or blocks a model build (ADR 0014).
"""

from __future__ import annotations

from pathlib import Path

from airflow.sdk import BaseOperator

from flywheel.config import DATA_DIR, ON_DATABRICKS

RETENTION_HOURS = 168  # 7 days, Delta's default


class DeltaMaintenanceOperator(BaseOperator):
    template_fields = ("tables",)

    def __init__(self, *, tables: list[str], retention_hours: int = RETENTION_HOURS, **kwargs):
        """tables: bronze table names, e.g. ["product_bookings", "product_clicks"]."""
        super().__init__(**kwargs)
        self.tables = tables
        self.retention_hours = retention_hours

    def execute(self, context) -> dict:
        if ON_DATABRICKS:
            # Unity Catalog managed tables: predictive optimization runs OPTIMIZE/VACUUM.
            self.log.info("Databricks target: maintenance is done by predictive optimization")
            return {"skipped": "databricks target"}
        from deltalake import DeltaTable  # imported here: only the worker needs it

        report = {}
        for table in self.tables:
            path = Path(DATA_DIR) / "lake" / "bronze" / table
            dt = DeltaTable(str(path))
            compact = dt.optimize.compact()
            removed = dt.vacuum(
                retention_hours=self.retention_hours,
                dry_run=False,
                enforce_retention_duration=True,
            )
            report[table] = {
                "files_added": compact.get("numFilesAdded"),
                "files_removed": compact.get("numFilesRemoved"),
                "vacuumed_files": len(removed),
                "version": dt.version(),
            }
            self.log.info("%s: %s", table, report[table])
        return report
