"""Profiler + rules on small hand-built event logs (no Spark needed)."""

from __future__ import annotations

import json

import pytest

from agents.spark_debugger.diagnose import diagnose
from agents.spark_debugger.profile_eventlog import profile


def _task(stage: int, ms: int, spill: int = 0, shuffle_read: int = 1000, gc: int = 0) -> dict:
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": stage,
        "Task End Reason": {"Reason": "Success"},
        "Task Info": {"Launch Time": 0, "Finish Time": ms},
        "Task Metrics": {
            "Executor Run Time": ms,
            "JVM GC Time": gc,
            "Memory Bytes Spilled": spill,
            "Disk Bytes Spilled": spill,
            "Shuffle Read Metrics": {
                "Remote Bytes Read": 0,
                "Local Bytes Read": shuffle_read,
                "Fetch Wait Time": 0,
            },
            "Shuffle Write Metrics": {"Shuffle Bytes Written": 0},
            "Input Metrics": {"Bytes Read": 0},
        },
    }


def _log(tmp_path, task_list, n_tasks, props=None, plan="SortMergeJoin"):
    events = [
        {"Event": "SparkListenerApplicationStart", "App Name": "t", "App ID": "a", "Timestamp": 0},
        {
            "Event": "SparkListenerEnvironmentUpdate",
            "Spark Properties": {"spark.master": "local[4]", **(props or {})},
        },
        {
            "Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart",
            "physicalPlanDescription": plan,
        },
        *task_list,
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {
                "Stage ID": 1,
                "Stage Name": "write at job.py:12",
                "Number of Tasks": n_tasks,
                "Submission Time": 0,
                "Completion Time": 20_000,
            },
        },
        {"Event": "SparkListenerApplicationEnd", "Timestamp": 21_000},
    ]
    path = tmp_path / "eventlog"
    path.write_text("\n".join(json.dumps(e) for e in events))
    return profile(path)


def test_profile_computes_task_ratios_and_call_site(tmp_path):
    prof = _log(tmp_path, [_task(1, 1000)] * 7 + [_task(1, 20_000)], n_tasks=8)
    stage = prof["stages"][0]
    assert stage["call_site"] == "write at job.py:12"
    assert stage["task_ms_median"] == 1000
    assert stage["task_max_over_median"] == 20
    assert prof["total_cores"] == 4


def test_skew_is_found_and_named_after_the_join(tmp_path):
    prof = _log(tmp_path, [_task(1, 1000)] * 7 + [_task(1, 20_000)], n_tasks=8)
    d = diagnose(prof)
    assert (d.cause, d.category, d.call_site) == ("skewed_join", "execution", "write at job.py:12")


def test_infrastructure_is_checked_before_execution(tmp_path):
    """One shuffle task on 4 cores: a config problem, reported before anything else."""
    prof = _log(
        tmp_path,
        [_task(1, 20_000, spill=50_000_000)],
        n_tasks=1,
        props={"spark.sql.shuffle.partitions": "1"},
    )
    assert diagnose(prof).cause == "too_few_shuffle_partitions"


def test_spill_and_udf(tmp_path):
    balanced = [_task(1, 2500, spill=5_000_000)] * 8
    assert (
        diagnose(_log(tmp_path, balanced, n_tasks=8, plan="HashAggregate")).cause == "memory_spill"
    )
    plain = [_task(1, 2500)] * 8
    udf = _log(tmp_path, plain, n_tasks=8, plan="BatchEvalPython [normalize(query)]")
    assert diagnose(udf).cause == "python_udf"


@pytest.mark.parametrize("plan", ["HashAggregate", "BroadcastHashJoin"])
def test_healthy_job_has_no_diagnosis(tmp_path, plan):
    prof = _log(tmp_path, [_task(1, 2500)] * 8, n_tasks=8, plan=plan)
    assert diagnose(prof).cause == "none"
