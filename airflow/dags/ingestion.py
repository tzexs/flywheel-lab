"""Ingestion DAGs: growth_<domain>_ingestion, built from airflow/include/source_producers.yml.

For every source the YAML assigns to a DAG:

    [wait_for_landing_<connector>] -> load_<connector> -> publish_<connector>

- wait_for_landing_*: only for daily files; waits for data/landing/<x>/date=<ds>/ (P4).
- load_*: `python -m ingestion --source <connector> --start <ds>` in the project's
  virtualenv. Replaces that day in the bronze Delta table (idempotent, ADR 0006) and
  writes the Airflow run_id into `_batch_id`.
- publish_*: an empty task that means "this source is ready for <ds>". Transformation
  DAGs wait for it with ExternalTaskSensors, so they depend on a stable task name,
  not on how loading is done.
"""

from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
from flywheel.config import DATA_DIR, FLYWHEEL_HOME, PROJECT_PYTHON, load_producers
from flywheel.schedule import dag_kwargs
from flywheel.tasks import check_slo_task, landing_sensor, watcher_task

producers = load_producers()

for dag_id in producers.ingestion_dag_ids():
    domain = dag_id.removeprefix("growth_").removesuffix("_ingestion")
    with DAG(dag_id=dag_id, doc_md=__doc__, **dag_kwargs(domain, "ingestion")) as dag:
        work = []
        for producer in producers.for_dag(dag_id):
            load = BashOperator(
                task_id=f"load_{producer.connector}",
                bash_command=(
                    f"{PROJECT_PYTHON} -m ingestion --source {producer.connector} "
                    "--start {{ ds }} --batch-id '{{ run_id }}'"
                ),
                cwd=str(FLYWHEEL_HOME),
                retries=2,
            )
            publish = EmptyOperator(task_id=producer.publish_task_id)
            if producer.landing:
                wait = landing_sensor(
                    task_id=f"wait_for_landing_{producer.connector}",
                    folder=f"{DATA_DIR}/landing/{producer.landing}/date={{{{ ds }}}}",
                    timeout_minutes=producers.landing_timeout_minutes,
                )
                wait >> load
                work.append(wait)
            load >> publish
            work += [load, publish]

        work >> watcher_task()
        work >> check_slo_task()

    globals()[dag_id] = dag
