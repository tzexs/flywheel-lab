"""Airflow DAG growth_experimentation_analysis: the rank_v2 analysis in PySpark (M4).

    wait_for_fct_experiment_visitor_outcomes_model_build -> analyse_rank_v2 -> watcher, check_slo

- The sensor waits for the experimentation dbt DAG's last mart for the same day. That
  mart is built after fct_ranking_requests (its own sensor in the dbt DAG), so both
  Parquet marts Spark reads are fresh.
- analyse_rank_v2 runs `python -m experimentation.run --no-report` in the project
  virtualenv: it rewrites the rank_v2 rows of data/lake/experiments/fct_experiment_results.
  The Markdown report is written by `make experiment`, not by every daily run.
- No DuckDB pool: Spark reads Parquet files, it does not write to the warehouse.
"""

from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG
from flywheel.config import FLYWHEEL_HOME, PROJECT_PYTHON, load_producers
from flywheel.schedule import dag_kwargs
from flywheel.tasks import check_slo_task, watcher_task

producers = load_producers()

with DAG(
    dag_id="growth_experimentation_analysis",
    doc_md=__doc__,
    **dag_kwargs("experimentation", "analysis"),
) as dag:
    wait = ExternalTaskSensor(
        task_id="wait_for_fct_experiment_visitor_outcomes_model_build",
        external_dag_id="growth_experimentation_transformations",
        external_task_id="fct_experiment_visitor_outcomes_model_build",
        allowed_states=["success"],
        failed_states=["failed", "upstream_failed", "skipped"],
        mode="reschedule",
        poke_interval=producers.ref_poke_interval_seconds,
        timeout=producers.ref_timeout_minutes * 60,
    )
    analyse = BashOperator(
        task_id="analyse_rank_v2",
        bash_command=f"{PROJECT_PYTHON} -m experimentation.run --no-report",
        cwd=str(FLYWHEEL_HOME),
    )
    wait >> analyse
    [wait, analyse] >> watcher_task()
    analyse >> check_slo_task()
