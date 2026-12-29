"""Rule-based pre-diagnosis of a profile: the decision tree of SKILL.md, in code (M6).

    uv run python -m agents.spark_debugger.diagnose <event log | app name>

Order (stop at the first clear root cause):
1. infrastructure / configuration: idle cores because of too few shuffle partitions;
2. Spark execution: skew, spill, GC pressure (in the slowest stages first);
3. code: Python UDFs, cartesian products.
Thresholds live in thresholds.yml. The LLM part of the debugger (the skill) starts from
this result and adds the source mapping, a diff and the expected effect.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass, field
from pathlib import Path

import yaml

from agents.spark_debugger.profile_eventlog import find_event_log, profile

THRESHOLDS = Path(__file__).with_name("thresholds.yml")

FIX_HINTS = {
    "too_few_shuffle_partitions": (
        "Raise spark.sql.shuffle.partitions to at least the number of cores (2-3x is "
        "typical), or enable AQE partition coalescing instead of a hard-coded low value."
    ),
    "skewed_join": (
        "One key dominates a shuffle. Broadcast the small side (or pre-aggregate it), "
        "salt the hot key, or enable AQE skew-join handling."
    ),
    "skewed_aggregation": (
        "One key dominates an aggregation shuffle: pre-aggregate before the shuffle or "
        "salt the hot key in two aggregation steps."
    ),
    "memory_spill": (
        "Execution memory is too small for this shuffle/sort: give it more memory "
        "(spark.executor.memory / spark.memory.fraction), use more partitions so each "
        "is smaller, or avoid collect_list-style aggregations."
    ),
    "gc_pressure": (
        "Too many objects on the heap: more memory, fewer cached objects, or less data per task."
    ),
    "python_udf": (
        "Rows leave the JVM for a Python worker (BatchEvalPython). Use a built-in "
        "function from pyspark.sql.functions, or a pandas UDF if no built-in exists."
    ),
    "cartesian_product": "A join without a usable key multiplies rows: add the join key.",
}


@dataclass
class Diagnosis:
    cause: str
    category: str  # infrastructure | execution | code | none
    stage_id: int | None
    call_site: str | None
    evidence: dict = field(default_factory=dict)
    fix_hint: str = ""

    def as_dict(self) -> dict:
        return asdict(self)


def load_thresholds(path: Path = THRESHOLDS) -> dict:
    return yaml.safe_load(path.read_text())


def diagnose(prof: dict, th: dict | None = None) -> Diagnosis:
    th = th or load_thresholds()
    cores = max(prof["total_cores"], 1)
    stages = [s for s in prof["stages"] if s["duration_s"] >= th["min_stage_seconds"]]
    stages.sort(key=lambda s: s["duration_s"], reverse=True)  # slowest first
    ops = prof["sql_plan_operators"]

    def found(cause: str, category: str, stage: dict | None, **evidence) -> Diagnosis:
        return Diagnosis(
            cause=cause,
            category=category,
            stage_id=stage["stage_id"] if stage else None,
            call_site=stage["call_site"] if stage else None,
            evidence=evidence,
            fix_hint=FIX_HINTS[cause],
        )

    # 1. Infrastructure / configuration
    for s in stages:
        if (
            s["shuffle_read_bytes"] > 0
            and s["n_tasks"] < cores * th["infrastructure"]["min_shuffle_tasks_per_core"]
        ):
            return found(
                "too_few_shuffle_partitions",
                "infrastructure",
                s,
                n_tasks=s["n_tasks"],
                total_cores=cores,
                shuffle_partitions=prof["config"]["shuffle_partitions"],
                stage_seconds=s["duration_s"],
            )

    # 2. Spark execution
    ex = th["execution"]
    for s in stages:
        p95, top = s["task_p95_over_median"] or 0, s["task_max_over_median"] or 0
        if s["n_tasks"] > 1 and (
            p95 > ex["skew_p95_over_median"] or top > ex["skew_max_over_median"]
        ):
            is_join = any(ops.get(j) for j in ("SortMergeJoin", "ShuffledHashJoin"))
            return found(
                "skewed_join" if is_join else "skewed_aggregation",
                "execution",
                s,
                task_ms_median=s["task_ms_median"],
                task_ms_p95=s["task_ms_p95"],
                task_ms_max=s["task_ms_max"],
                p95_over_median=p95,
                max_over_median=top,
                join_operators={k: v for k, v in ops.items() if "Join" in k},
                adaptive_enabled=prof["config"]["adaptive_enabled"],
                auto_broadcast_threshold=prof["config"]["auto_broadcast_threshold"],
            )
    for s in stages:
        if s["spill_bytes"] > ex["spill_bytes"]:
            return found(
                "memory_spill",
                "execution",
                s,
                spill_memory_bytes=s["spill_memory_bytes"],
                spill_disk_bytes=s["spill_disk_bytes"],
                driver_memory=prof["config"]["driver_memory"],
                memory_fraction=prof["config"]["memory_fraction"],
                stage_seconds=s["duration_s"],
            )
    for s in stages:
        if s["gc_share"] > ex["gc_share"]:
            return found("gc_pressure", "execution", s, gc_share=s["gc_share"])

    # 3. Code
    code = th["code"]
    udf_nodes = {n: ops[n] for n in code["python_udf_nodes"] if ops.get(n)}
    if udf_nodes:
        return found("python_udf", "code", stages[0] if stages else None, plan_nodes=udf_nodes)
    cart = {n: ops[n] for n in code["cartesian_nodes"] if ops.get(n)}
    if cart:
        return found("cartesian_product", "code", stages[0] if stages else None, plan_nodes=cart)

    return Diagnosis("none", "none", None, None, {"note": "no rule fired"}, "")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", help="event log path, or an app name (newest log wins)")
    args = parser.parse_args()
    prof = profile(find_event_log(args.log))
    print(
        json.dumps(
            {
                "diagnosis": diagnose(prof).as_dict(),
                "top_slowest_stages": prof["top_slowest_stages"],
                "config": prof["config"],
                "total_cores": prof["total_cores"],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
