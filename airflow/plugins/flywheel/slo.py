"""SLO deadlines: when must a DAG run be finished? (rules in airflow/include/slos.yml)"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass(frozen=True)
class SloVerdict:
    checked: bool
    missed: bool
    deadline: datetime | None
    reason: str


def evaluate_slo(
    *,
    run_type: str,
    slo_minutes: int,
    data_interval_end: datetime | None,
    run_started_at: datetime,
    finished_at: datetime,
    conf_override_minutes: int | None = None,
) -> SloVerdict:
    """Decide whether a run missed its SLO.

    run_type is Airflow's DagRunType value: "scheduled", "manual", "backfill", ...
    """
    if run_type == "backfill":
        return SloVerdict(False, False, None, "backfills are not checked")
    minutes = conf_override_minutes if conf_override_minutes is not None else slo_minutes
    if run_type == "scheduled" and data_interval_end is not None:
        deadline = data_interval_end + timedelta(minutes=minutes)
        basis = "scheduled time"
    else:
        deadline = run_started_at + timedelta(minutes=minutes)
        basis = "run start"
    missed = finished_at > deadline
    late_by = finished_at - deadline
    reason = (
        f"finished {_fmt(late_by)} after the deadline ({minutes} min after {basis})"
        if missed
        else f"finished within {minutes} min after {basis}"
    )
    return SloVerdict(True, missed, deadline, reason)


def _fmt(delta: timedelta) -> str:
    minutes, seconds = divmod(int(delta.total_seconds()), 60)
    return f"{minutes} min {seconds} s" if minutes else f"{seconds} s"
