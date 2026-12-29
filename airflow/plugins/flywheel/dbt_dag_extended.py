"""DbtDagExtended: one Airflow DAG per dbt `dag_id:` tag, with cross-DAG sensors added.

Cosmos (DbtDag) turns dbt nodes into Airflow tasks. This subclass adds what a
multi-DAG setup needs, all derived from the simplified manifest, never hand-written:

1. Selection: render only the nodes tagged `dag_id:<this dag>`.
2. Source sensors: for each bronze source a model reads, an ExternalTaskSensor on the
   ingestion task that publishes it (airflow/include/source_producers.yml), upstream
   of every model reading it.
3. Ref sensors: for each model/seed owned by another DAG that a model here depends on,
   an ExternalTaskSensor on that model's task in the other DAG. One sensor per upstream
   task, even if several local models need it (deduplicated).
4. After the dbt tasks: Delta maintenance of the bronze tables read, the dbt report,
   the watcher and the SLO check (flywheel.tasks).

Every dbt task:
- runs `dbt build --select <node>` (TestBehavior.BUILD: the model, then its tests);
- uses the `duckdb_warehouse` pool (1 slot), because DuckDB has one writer per file
  (on the Databricks target, ADR 0020, the default pool: the warehouse handles concurrency);
- gets the run's day as dbt vars start_date/end_date, for the incremental models.

Sensors use mode="reschedule": while waiting they free their worker slot.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from cosmos import (
    DbtDag,
    ExecutionConfig,
    LoadMode,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
    TestBehavior,
)

from flywheel.config import (
    DBT_EXECUTABLE,
    DBT_POOL,
    DBT_PROJECT_DIR,
    DBT_TARGET,
    MANIFEST_PATH,
    load_producers,
)
from flywheel.dbt_results import keep_run_results
from flywheel.delta_maintenance import DeltaMaintenanceOperator
from flywheel.manifest import Manifest
from flywheel.tasks import check_slo_task, report_dbt_results_task, watcher_task

# The run's business day (see flywheel/schedule.py for the schedule).
DBT_WINDOW_VARS = {"start_date": "{{ ds }}", "end_date": "{{ ds }}"}


class DbtDagExtended(DbtDag):
    def __init__(self, *, dag_id: str, manifest: Manifest | None = None, **kwargs: Any):
        self.manifest = manifest or Manifest.load(MANIFEST_PATH)
        self.producers = load_producers()
        super().__init__(
            dag_id=dag_id,
            project_config=ProjectConfig(
                dbt_project_path=DBT_PROJECT_DIR,
                manifest_path=MANIFEST_PATH,
                project_name=self.manifest.project_name,
            ),
            profile_config=ProfileConfig(
                profile_name="flywheel",
                target_name=DBT_TARGET,
                profiles_yml_filepath=DBT_PROJECT_DIR / "profiles.yml",
            ),
            execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE),
            render_config=RenderConfig(
                load_method=LoadMode.DBT_MANIFEST,
                select=[f"tag:dag_id:{dag_id}"],
                test_behavior=TestBehavior.BUILD,
            ),
            operator_args={
                "pool": DBT_POOL,
                # Equal weights: the scheduler then serves the single pool slot by logical
                # date, oldest day first across all DAGs. The default ("downstream" weight)
                # let tasks with many descendants (conversion staging) jump the queue and
                # starved the experimentation DAG during a backfill.
                "priority_weight": 1,
                "weight_rule": "absolute",
                "vars": DBT_WINDOW_VARS,
                "append_env": True,  # FLYWHEEL_DATA_DIR, HOME (DuckDB extensions)
                "callback": keep_run_results,
                "install_deps": False,  # no dbt packages
            },
            **kwargs,
        )
        with self:
            self._add_source_sensors()
            self._add_ref_sensors()
            self._add_closing_tasks()

    # --- sensors ---------------------------------------------------------------------
    def _add_source_sensors(self) -> None:
        for dep in self.manifest.source_dependencies(self.dag_id):
            producer = self.producers.sources[dep.source_key]
            sensor = ExternalTaskSensor(
                task_id=f"wait_for_{producer.publish_task_id}",
                external_dag_id=producer.dag_id,
                external_task_id=producer.publish_task_id,
                allowed_states=["success"],
                failed_states=["failed", "upstream_failed", "skipped"],
                mode="reschedule",
                poke_interval=producer.poke_interval_seconds,
                timeout=producer.timeout_minutes * 60,
            )
            for consumer in dep.consumers:
                sensor >> self.task_dict[consumer]

    def _add_ref_sensors(self) -> None:
        for ref in self.manifest.cross_dag_refs(self.dag_id):
            sensor = ExternalTaskSensor(
                task_id=f"wait_for_{ref.upstream_task_id}",
                external_dag_id=ref.upstream_dag_id,
                external_task_id=ref.upstream_task_id,
                allowed_states=["success"],
                failed_states=["failed", "upstream_failed", "skipped"],
                mode="reschedule",
                poke_interval=self.producers.ref_poke_interval_seconds,
                timeout=self.producers.ref_timeout_minutes * 60,
            )
            for consumer in ref.consumers:
                sensor >> self.task_dict[consumer]

    # --- after dbt -------------------------------------------------------------------
    def _add_closing_tasks(self) -> None:
        dbt_tasks = [self.task_dict[n.task_id] for n in self.manifest.owned(self.dag_id)]
        sensors = [t for t in self.tasks if t.task_id.startswith("wait_for_")]

        bronze_tables = [
            self.producers.sources[key].connector for key in self.manifest.sources_read(self.dag_id)
        ]
        closing = [report_dbt_results_task()]
        if bronze_tables:
            closing.append(
                DeltaMaintenanceOperator(
                    task_id="maintain_bronze_tables",
                    tables=bronze_tables,
                    trigger_rule="all_done",
                    retries=2,
                    retry_delay=timedelta(minutes=1),
                )
            )
        for task in closing:
            dbt_tasks >> task

        # The watcher looks at sensors and dbt tasks only: a failed maintenance task
        # alerts (on_failure_callback) but does not turn a good data run into a failed one.
        watcher = watcher_task()
        check_slo = check_slo_task()
        [*sensors, *dbt_tasks] >> watcher
        [*dbt_tasks, *closing] >> check_slo


def transformation_dag(domain: str) -> DbtDagExtended:
    """The DAG growth_<domain>_transformations, for one file in airflow/dags/.

    One DAG per file on purpose: when a task starts, Airflow parses that task's DAG
    file again, and building a Cosmos DAG takes seconds. With all four DAGs in one
    file, every task built all four (and under load hit the 30 s import timeout).
    """
    from flywheel.schedule import dag_kwargs

    return DbtDagExtended(
        dag_id=f"growth_{domain}_transformations",
        doc_md=f"dbt models tagged dag_id:growth_{domain}_transformations, built by Cosmos.",
        **dag_kwargs(domain, "transformations"),
    )
