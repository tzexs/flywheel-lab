"""Spark event log (JSON lines) -> compact profile JSON (M6).

    uv run python -m agents.spark_debugger.profile_eventlog <event log | app name> [-o out.json]

The profile is what the debugger (rules and the Claude Code skill) reasons about,
instead of the raw log, which is thousands of lines:
- config: shuffle partitions, AQE, broadcast threshold, memory settings, cores;
- per stage: duration, tasks, task duration median / p95 / max and their ratios,
  shuffle read / write bytes, fetch wait, spill (memory, disk), GC share, input bytes,
  and the call site (stage name; see experimentation.spark.spark_step);
- SQL: physical plan operators (joins, Python UDF nodes);
- top 3 slowest stages.
"""

from __future__ import annotations

import argparse
import json
import statistics
from collections import Counter, defaultdict
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
EVENT_LOG_DIR = REPO_ROOT / "data" / "spark-events"

PLAN_OPERATORS = [
    "SortMergeJoin",
    "BroadcastHashJoin",
    "ShuffledHashJoin",
    "BroadcastNestedLoopJoin",
    "CartesianProduct",
    "BatchEvalPython",
    "ArrowEvalPython",
    "HashAggregate",
    "ObjectHashAggregate",
    "SortAggregate",
    "Exchange",
    "Sort",
]


def find_event_log(name_or_path: str, log_dir: Path = EVENT_LOG_DIR) -> Path:
    """A path, or the newest log in data/spark-events/ whose app name matches."""
    path = Path(name_or_path)
    if path.exists():
        return path
    candidates = []
    for log in log_dir.glob("*"):
        with log.open() as f:
            for line in f:
                if '"SparkListenerApplicationStart"' in line:
                    if json.loads(line).get("App Name") == name_or_path:
                        candidates.append(log)
                    break
    if not candidates:
        raise SystemExit(f"No event log for {name_or_path!r} in {log_dir}")
    return max(candidates, key=lambda p: p.stat().st_mtime)


def _pct(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, round(q * (len(ordered) - 1))))
    return ordered[idx]


def profile(path: Path) -> dict:
    app: dict = {}
    props: dict = {}
    cores = 0
    executors = set()
    stages: dict[int, dict] = {}
    tasks: dict[int, list[dict]] = defaultdict(list)
    plan_ops: Counter = Counter()

    with Path(path).open() as f:
        for line in f:
            e = json.loads(line)
            kind = e["Event"]
            if kind == "SparkListenerApplicationStart":
                app = {"name": e.get("App Name"), "id": e.get("App ID"), "start": e["Timestamp"]}
            elif kind == "SparkListenerApplicationEnd":
                app["end"] = e["Timestamp"]
            elif kind == "SparkListenerEnvironmentUpdate":
                props = dict(e.get("Spark Properties", {}))
            elif kind == "SparkListenerExecutorAdded":
                executors.add(e["Executor ID"])
                cores += e["Executor Info"]["Total Cores"]
            elif kind == "SparkListenerStageCompleted":
                info = e["Stage Info"]
                stages[info["Stage ID"]] = info
            elif kind == "SparkListenerTaskEnd":
                if e.get("Task End Reason", {}).get("Reason") == "Success":
                    tasks[e["Stage ID"]].append(e)
            elif kind.endswith("SparkListenerSQLExecutionStart"):
                plan = e.get("physicalPlanDescription", "")
                for op in PLAN_OPERATORS:
                    plan_ops[op] += plan.count(op)

    if cores == 0 and props.get("spark.master", "").startswith("local["):
        cores = int(props["spark.master"][6:-1] or 1)

    stage_profiles = [_stage_profile(info, tasks[sid]) for sid, info in sorted(stages.items())]
    duration = (app.get("end", app.get("start", 0)) - app.get("start", 0)) / 1000
    slowest = sorted(stage_profiles, key=lambda s: s["duration_s"], reverse=True)[:3]
    return {
        "app_name": app.get("name"),
        "app_id": app.get("id"),
        "event_log": str(path),
        "duration_s": round(duration, 2),
        "executors": len(executors),
        "total_cores": cores,
        "config": {
            "master": props.get("spark.master"),
            "shuffle_partitions": int(props.get("spark.sql.shuffle.partitions", 200)),
            "adaptive_enabled": props.get("spark.sql.adaptive.enabled", "true") == "true",
            "auto_broadcast_threshold": props.get("spark.sql.autoBroadcastJoinThreshold", "10MB"),
            "driver_memory": props.get("spark.driver.memory"),
            "executor_memory": props.get("spark.executor.memory"),
            "memory_fraction": float(props.get("spark.memory.fraction", 0.6)),
        },
        "sql_plan_operators": {op: n for op, n in plan_ops.items() if n},
        "stages": stage_profiles,
        "top_slowest_stages": [
            {
                k: s[k]
                for k in (
                    "stage_id",
                    "call_site",
                    "duration_s",
                    "n_tasks",
                    "task_p95_over_median",
                    "spill_bytes",
                )
            }
            for s in slowest
        ],
    }


def _metric(task: dict, *path: str) -> float:
    value = task.get("Task Metrics", {})
    for key in path:
        value = value.get(key, 0) if isinstance(value, dict) else 0
    return float(value or 0)


def _stage_profile(info: dict, stage_tasks: list[dict]) -> dict:
    durations = [t["Task Info"]["Finish Time"] - t["Task Info"]["Launch Time"] for t in stage_tasks]
    run_time = sum(_metric(t, "Executor Run Time") for t in stage_tasks)
    gc_time = sum(_metric(t, "JVM GC Time") for t in stage_tasks)
    median = statistics.median(durations) if durations else 0.0
    p95, top = _pct(durations, 0.95), max(durations, default=0)
    spill_mem = sum(_metric(t, "Memory Bytes Spilled") for t in stage_tasks)
    spill_disk = sum(_metric(t, "Disk Bytes Spilled") for t in stage_tasks)
    shuffle_read = sum(
        _metric(t, "Shuffle Read Metrics", "Remote Bytes Read")
        + _metric(t, "Shuffle Read Metrics", "Local Bytes Read")
        for t in stage_tasks
    )
    return {
        "stage_id": info["Stage ID"],
        "call_site": info.get("Stage Name"),
        "n_tasks": info.get("Number of Tasks", len(stage_tasks)),
        "duration_s": round(
            (info.get("Completion Time", 0) - info.get("Submission Time", 0)) / 1000, 3
        ),
        "task_ms_median": median,
        "task_ms_p95": p95,
        "task_ms_max": top,
        "task_p95_over_median": round(p95 / median, 2) if median else None,
        "task_max_over_median": round(top / median, 2) if median else None,
        "shuffle_read_bytes": int(shuffle_read),
        "shuffle_write_bytes": int(
            sum(_metric(t, "Shuffle Write Metrics", "Shuffle Bytes Written") for t in stage_tasks)
        ),
        "fetch_wait_ms": int(
            sum(_metric(t, "Shuffle Read Metrics", "Fetch Wait Time") for t in stage_tasks)
        ),
        "spill_memory_bytes": int(spill_mem),
        "spill_disk_bytes": int(spill_disk),
        "spill_bytes": int(spill_mem + spill_disk),
        "gc_share": round(gc_time / run_time, 3) if run_time else 0.0,
        "input_bytes": int(sum(_metric(t, "Input Metrics", "Bytes Read") for t in stage_tasks)),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", help="event log path, or an app name (newest log wins)")
    parser.add_argument("-o", "--output")
    args = parser.parse_args()
    result = json.dumps(profile(find_event_log(args.log)), indent=2)
    if args.output:
        Path(args.output).write_text(result)
    print(result)


if __name__ == "__main__":
    main()
