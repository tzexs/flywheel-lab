"""Tasks and callbacks every Flywheel DAG shares: alerts, SLO check, dbt report, watcher.

Each DAG ends the same way:

    ... work tasks ... ─┬─> report_dbt_results (transformations only, all_done)
                        ├─> watcher            (one_failed: makes the run fail)
                        └─> check_slo          (all_done: alert on a deadline miss)

Why a watcher: tasks with trigger_rule all_done always run and usually succeed, and
Airflow decides a run's state from its last tasks. Without the watcher a run whose
model failed would end "success" because check_slo succeeded. The watcher only runs
when something upstream failed, and then fails itself.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from airflow.exceptions import AirflowException
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.task.trigger_rule import TriggerRule

from flywheel.alerts import send_alert
from flywheel.config import load_slos
from flywheel.dbt_results import problems_in_run
from flywheel.slo import evaluate_slo


# --- callbacks -------------------------------------------------------------------------
def alert_on_failure(context) -> None:
    """on_failure_callback for every task: one alert per failed task."""
    ti = context["ti"]
    send_alert(
        "task_failed",
        ti.dag_id,
        context["run_id"],
        f"Task {ti.task_id} failed (try {ti.try_number}): {context.get('exception')}",
        {"task_id": ti.task_id, "logical_date": str(context.get("logical_date"))},
    )


# --- SLO -------------------------------------------------------------------------------
def _check_slo(**context) -> dict:
    dag_run = context["dag_run"]
    dag_id = context["ti"].dag_id
    override = (dag_run.conf or {}).get("slo_minutes")
    verdict = evaluate_slo(
        run_type=str(getattr(dag_run.run_type, "value", dag_run.run_type)),
        slo_minutes=load_slos()[dag_id],
        data_interval_end=dag_run.data_interval_end,
        run_started_at=dag_run.start_date,
        finished_at=datetime.now(UTC),
        conf_override_minutes=int(override) if override is not None else None,
    )
    if verdict.missed:
        send_alert(
            "slo_miss",
            dag_id,
            context["run_id"],
            f"SLO missed: {verdict.reason}",
            {"deadline": verdict.deadline},
        )
    return {"checked": verdict.checked, "missed": verdict.missed, "reason": verdict.reason}


def check_slo_task() -> PythonOperator:
    return PythonOperator(
        task_id="check_slo",
        python_callable=_check_slo,
        trigger_rule=TriggerRule.ALL_DONE,
        on_failure_callback=None,
    )


# --- dbt results -----------------------------------------------------------------------
def _report_dbt_results(**context) -> list[dict]:
    dag_id = context["ti"].dag_id
    found = problems_in_run(dag_id, context["run_id"])
    for problem in found:
        failures = problem["failures"]
        what = f"{failures} rows" if failures is not None else problem["message"][:200]
        send_alert(
            problem["kind"],
            dag_id,
            context["run_id"],
            f"dbt {problem['status'].upper()}: {problem['node']} ({what})",
            problem,
        )
    return found


def report_dbt_results_task() -> PythonOperator:
    return PythonOperator(
        task_id="report_dbt_results",
        python_callable=_report_dbt_results,
        trigger_rule=TriggerRule.ALL_DONE,
    )


# --- watcher ---------------------------------------------------------------------------
def _fail(**_) -> None:
    raise AirflowException("An upstream task failed; marking the run as failed.")


def watcher_task() -> PythonOperator:
    return PythonOperator(
        task_id="watcher",
        python_callable=_fail,
        trigger_rule=TriggerRule.ONE_FAILED,
        retries=0,
        on_failure_callback=None,  # the failed task already alerted
    )


# --- landing files ---------------------------------------------------------------------
def _landed(folder: str) -> bool:
    return Path(folder).is_dir() and any(Path(folder).glob("*.parquet"))


def landing_sensor(task_id: str, folder: str, timeout_minutes: int) -> PythonSensor:
    """Wait (without holding a worker slot) until a daily landing folder has its file."""
    return PythonSensor(
        task_id=task_id,
        python_callable=_landed,
        op_kwargs={"folder": folder},
        mode="reschedule",
        poke_interval=30,
        timeout=timeout_minutes * 60,
    )
