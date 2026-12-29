"""The schedule every Flywheel DAG shares (ADR 0011).

Daily at 03:00 UTC, with classic data intervals: the run for business day D covers
[D 03:00, D+1 03:00) and executes at D+1 03:00. Inside a task, `{{ ds }}` is D, the day
whose files are loaded and whose rows dbt rebuilds. Airflow 3's default for a cron
string is a CronTriggerTimetable (no interval, ds = the run day), which would make
every task compute "yesterday"; the explicit CronDataIntervalTimetable avoids that.

start/end come from the generated data window, so the scheduler never creates runs for
days that have no data. catchup=False: history is loaded with explicit backfills.
"""

from __future__ import annotations

from datetime import UTC, datetime, time, timedelta

from airflow.timetables.interval import CronDataIntervalTimetable

from flywheel.config import data_window
from flywheel.tasks import alert_on_failure

SCHEDULE_HOUR_UTC = 3  # matches scheduled_run_hour_utc in data/landing/_arrivals.json


def dag_kwargs(domain: str, purpose: str) -> dict:
    first_day, last_day = data_window()
    return {
        "schedule": CronDataIntervalTimetable(f"0 {SCHEDULE_HOUR_UTC} * * *", timezone="UTC"),
        "start_date": datetime.combine(first_day, time(SCHEDULE_HOUR_UTC), tzinfo=UTC),
        "end_date": datetime.combine(last_day, time(SCHEDULE_HOUR_UTC), tzinfo=UTC),
        "catchup": False,
        "max_active_runs": 1,  # days run in order; incremental windows never overlap
        "tags": [f"domain:{domain}", purpose],
        "default_args": {
            "owner": "growth-data",
            "retries": 1,
            "retry_delay": timedelta(minutes=1),
            "on_failure_callback": alert_on_failure,
        },
    }
