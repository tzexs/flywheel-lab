"""Keep each dbt task's run_results.json and find the failed or warning results in them.

Cosmos runs every dbt command in a temporary copy of the project, so run_results.json
disappears with it. `keep_run_results` is passed to Cosmos as a callback: Cosmos calls
it after dbt finishes (also when dbt failed), and it copies the file to
logs/dbt_runs/<dag_id>/<run_id>/<task_id>.json. The DAG's `report_dbt_results` task then
reads every file of the run and alerts on what went wrong, including WARN results,
which never fail a task (P3's orphan ad spend is one).
"""

from __future__ import annotations

import json
import re
import shutil
from pathlib import Path

from flywheel.config import DBT_RESULTS_DIR

PROBLEM_STATUSES = {"error": "dbt_test_error", "fail": "dbt_test_error", "warn": "dbt_test_warn"}


def run_dir(dag_id: str, run_id: str, root: Path = DBT_RESULTS_DIR) -> Path:
    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    return root / dag_id / safe_run_id


def keep_run_results(project_dir: str, context: dict, **_: object) -> None:
    """Cosmos callback: copy target/run_results.json out of the temporary project dir."""
    source = Path(project_dir) / "target" / "run_results.json"
    if not source.exists():
        return
    ti = context["ti"]
    target = run_dir(ti.dag_id, context["run_id"]) / f"{ti.task_id}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)


def problems(run_results: dict) -> list[dict]:
    """Results whose status is error, fail or warn, in a small readable form."""
    found = []
    for result in run_results.get("results", []):
        status = result.get("status")
        if status in PROBLEM_STATUSES:
            found.append(
                {
                    "kind": PROBLEM_STATUSES[status],
                    "node": result["unique_id"],
                    "status": status,
                    "failures": result.get("failures"),
                    "message": (result.get("message") or "").strip(),
                }
            )
    return found


def problems_in_run(dag_id: str, run_id: str, root: Path = DBT_RESULTS_DIR) -> list[dict]:
    """Problems of every dbt task in the run, one per dbt node.

    A test with two parents (e.g. a relationships test) runs in the task of each parent,
    because dbt's default indirect selection ("eager") picks a test when any parent is
    selected. Same node, same alert: keep the first (ADR 0012).
    """
    found: dict[str, dict] = {}
    for path in sorted(run_dir(dag_id, run_id, root).glob("*.json")):
        for problem in problems(json.loads(path.read_text())):
            found.setdefault(problem["node"], problem)
    return list(found.values())
