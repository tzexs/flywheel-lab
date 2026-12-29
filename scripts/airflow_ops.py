"""Drive the local Airflow from the host: backfill, status, and the P4 late-data demo.

    uv run python scripts/airflow_ops.py backfill --start 2026-11-13 --end 2026-11-19
    uv run python scripts/airflow_ops.py status
    uv run python scripts/airflow_ops.py demo-late-data

Talks to Airflow two ways:
- Airflow's REST API on http://localhost:8080 (fast: reading runs and task states,
  unpausing, triggering). With no login configured, GET /auth/token hands out a token.
- `docker compose exec airflow-scheduler airflow ...` for `airflow backfill create`.
Run it through make (make airflow-backfill / airflow-status / demo-late-data).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from datetime import date, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "airflow" / "plugins"))
from flywheel.config import ANALYSIS_DAG_IDS, MANIFEST_PATH, load_producers  # noqa: E402
from flywheel.manifest import Manifest  # noqa: E402

API = "http://localhost:8080"
DAG_PREFIX = "growth_"
DONE = {"success", "failed"}


# --- Airflow access ------------------------------------------------------------------------
class Airflow:
    def __init__(self, base: str = API):
        self.base = base
        try:
            with urllib.request.urlopen(f"{base}/auth/token", timeout=10) as resp:
                self.token = json.load(resp)["access_token"]
        except OSError as exc:
            raise SystemExit(
                f"Airflow is not reachable at {base}: run `make airflow-up`. ({exc})"
            ) from None

    def call(self, method: str, path: str, body: dict | None = None) -> dict:
        request = urllib.request.Request(
            f"{self.base}/api/v2{path}",
            method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=30) as resp:
            return json.load(resp)

    def dag_ids(self) -> list[str]:
        dags = self.call("GET", f"/dags?dag_id_pattern={DAG_PREFIX}&limit=100")["dags"]
        return sorted(d["dag_id"] for d in dags)

    def wait_for_dags(self, expected: list[str], timeout_seconds: int = 180) -> None:
        """Right after a restart or a DAG file change, the dag-processor may not have
        registered every DAG yet. Starting a backfill then would silently skip one."""
        deadline = time.monotonic() + timeout_seconds
        while missing := sorted(set(expected) - set(self.dag_ids())):
            if time.monotonic() > deadline:
                raise SystemExit(f"DAGs not registered in Airflow: {missing}. Check import errors.")
            print(f"  waiting for the dag-processor to register {missing} ...", flush=True)
            time.sleep(10)

    def set_paused(self, dag_id: str, paused: bool) -> None:
        self.call("PATCH", f"/dags/{dag_id}", {"is_paused": paused})

    def runs(self, dag_id: str, start: str, end: str) -> list[dict]:
        query = (
            f"logical_date_gte={start}T00:00:00Z&logical_date_lte={end}T23:59:59Z"
            "&order_by=logical_date&limit=100"
        )
        return self.call("GET", f"/dags/{dag_id}/dagRuns?{query}")["dag_runs"]

    def task_states(self, dag_id: str, run_id: str) -> dict[str, str]:
        path = f"/dags/{dag_id}/dagRuns/{urllib.request.quote(run_id, safe='')}/taskInstances"
        instances = self.call("GET", f"{path}?limit=200")["task_instances"]
        return {ti["task_id"]: ti["state"] or "none" for ti in instances}

    def trigger(self, dag_id: str, logical_date: str, conf: dict) -> str:
        run_id = f"manual__p4_demo__{datetime.now():%Y%m%dT%H%M%S}"
        body = {"dag_run_id": run_id, "logical_date": logical_date, "conf": conf}
        return self.call("POST", f"/dags/{dag_id}/dagRuns", body)["dag_run_id"]


def compose_env() -> dict[str, str]:
    env = dict(os.environ)
    env.setdefault("FLYWHEEL_HOME", str(REPO_ROOT))
    env.setdefault("AIRFLOW_UID", str(os.getuid()))
    return env


def airflow_cli(*args: str) -> str:
    cmd = ["docker", "compose", "exec", "-T", "airflow-scheduler", "airflow", *args]
    result = subprocess.run(cmd, cwd=REPO_ROOT, env=compose_env(), capture_output=True, text=True)
    if result.returncode != 0:
        raise SystemExit(f"{' '.join(args)} failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout


# --- backfill ------------------------------------------------------------------------------
def expected_dag_ids() -> list[str]:
    """The DAGs that must exist: one per dbt dag_id tag, one per ingestion group, + analysis."""
    dbt_dags = Manifest.load(MANIFEST_PATH).dag_ids()
    return sorted(dbt_dags + load_producers().ingestion_dag_ids() + ANALYSIS_DAG_IDS)


def backfill(start: str, end: str, timeout_minutes: int = 120) -> int:
    af = Airflow()
    dags = expected_dag_ids()
    af.wait_for_dags(dags)
    days = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    print(f"Backfilling {len(dags)} DAGs x {days} days ({start} .. {end}).")
    for dag_id in dags:
        # Unpaused so their runs execute. No scheduled runs appear: end_date is in the past
        # and catchup=False (ADR 0011).
        af.set_paused(dag_id, False)
        # Runs start at 03:00, so the window must reach the end of the last day.
        airflow_cli(
            *("backfill", "create", "--dag-id", dag_id),
            *("--from-date", f"{start}T00:00:00+00:00", "--to-date", f"{end}T23:59:59+00:00"),
            *("--max-active-runs", "1", "--reprocess-behavior", "completed"),
        )
    started = time.monotonic()
    while True:
        runs = {dag_id: af.runs(dag_id, start, end) for dag_id in dags}
        finished = sum(r["state"] in DONE for rs in runs.values() for r in rs)
        total = sum(len(rs) for rs in runs.values())
        elapsed = time.monotonic() - started
        print(f"  [{elapsed / 60:4.1f} min] {finished}/{total} runs finished", flush=True)
        if total == len(dags) * days and finished == total:
            break
        if elapsed > timeout_minutes * 60:
            print("Timed out waiting for the backfill.")
            break
        time.sleep(30)
    print_runs(runs)
    failed = [r for rs in runs.values() for r in rs if r["state"] != "success"]
    print(
        f"\nBackfill took {(time.monotonic() - started) / 60:.1f} min; "
        f"{total - len(failed)}/{total} runs succeeded."
    )
    return 1 if failed else 0


def print_runs(runs: dict[str, list[dict]]) -> None:
    print(f"\n{'DAG':42} {'logical date':12} {'type':9} {'state':8} duration")
    for dag_id, rs in runs.items():
        for r in rs:
            duration = ""
            if r.get("start_date") and r.get("end_date"):
                secs = (
                    datetime.fromisoformat(r["end_date"]) - datetime.fromisoformat(r["start_date"])
                ).total_seconds()
                duration = f"{secs / 60:.1f} min"
            day = r["logical_date"][:10]
            print(f"{dag_id:42} {day:12} {r['run_type']:9} {r['state']:8} {duration}")


# --- status --------------------------------------------------------------------------------
def status() -> int:
    af = Airflow()
    runs = {d: af.runs(d, "2026-01-01", "2027-12-31")[-3:] for d in af.dag_ids()}
    print_runs(runs)
    return 0


# --- P4 demo -------------------------------------------------------------------------------
def demo_late_data(hold_seconds: int = 150, slo_minutes: int = 2) -> int:
    """Hold back the late day's product files, run that day, watch sensors wait, then land them."""
    af = Airflow()
    arrivals = json.loads((REPO_ROOT / "data" / "landing" / "_arrivals.json").read_text())
    late_sources = arrivals["late_sources"]
    landing = REPO_ROOT / "data" / "landing"
    held = landing / "_held_for_demo"
    ingestion, transformations = "growth_conversion_ingestion", "growth_conversion_transformations"
    alerts_file = REPO_ROOT / "logs" / "alerts.jsonl"
    alerts_before = len(alerts_file.read_text().splitlines()) if alerts_file.exists() else 0

    active = [
        f"{d} {r['logical_date'][:10]}"
        for d in af.dag_ids()
        for r in af.runs(d, "2026-01-01", "2027-12-31")
        if r["state"] in ("running", "queued")
    ]
    if active:
        # They would compete for the DuckDB pool and for max_active_runs=1.
        raise SystemExit(f"Other runs are active; wait for them or stop them first: {active}")
    late_day = arrivals["late_date"]
    print(
        f"1. P4: {late_day}'s product files have not landed yet "
        "(normally they land at 01:00; this day at 11:00, after the 03:00 run)."
    )
    held.mkdir(exist_ok=True)
    moved = []
    try:
        for source in late_sources:
            folder = landing / source / f"date={late_day}"
            if folder.exists():
                shutil.move(str(folder), str(held / source))
                moved.append(source)
        print(f"   Held back: {', '.join(moved)} -> data/landing/_held_for_demo/")

        print(f"2. The 03:00 run for {late_day} starts (manual runs, demo SLO {slo_minutes} min).")
        logical_date = f"{late_day}T03:00:00Z"
        run_ids = {}
        for dag_id in (ingestion, transformations):
            af.set_paused(dag_id, False)
            run_ids[dag_id] = af.trigger(dag_id, logical_date, {"slo_minutes": slo_minutes})

        print(f"3. Sensors wait instead of loading an empty day ({hold_seconds} s):")
        deadline = time.monotonic() + hold_seconds
        while time.monotonic() < deadline:
            time.sleep(30)
            show_waiting(af, run_ids)
    finally:
        for source in moved:
            shutil.move(str(held / source), str(landing / source / f"date={late_day}"))
        if held.exists() and not any(held.iterdir()):
            held.rmdir()
    print("4. The files land (late). Sensors see them; loads and dbt run.")

    while True:
        time.sleep(20)
        states = {
            d: af.call("GET", f"/dags/{d}/dagRuns/{urllib.request.quote(r, safe='')}")["state"]
            for d, r in run_ids.items()
        }
        print(f"   {states}", flush=True)
        if all(s in DONE for s in states.values()):
            break

    print("5. Alerts sent for the demo runs (logs/alerts.jsonl):")
    lines = alerts_file.read_text().splitlines()[alerts_before:] if alerts_file.exists() else []
    demo_runs = set(run_ids.values())
    demo_alerts = [a for a in map(json.loads, lines) if a["run_id"] in demo_runs]
    for alert in demo_alerts:
        print(f"   [{alert['kind']}] {alert['dag_id']}: {alert['message']}")
    if not any(a["kind"] == "slo_miss" for a in demo_alerts):
        print("   (no SLO miss: the demo expected one)")
        return 1
    return 0


def show_waiting(af: Airflow, run_ids: dict[str, str]) -> None:
    for dag_id, run_id in run_ids.items():
        states = af.task_states(dag_id, run_id)
        waiting = sorted(
            t
            for t, s in states.items()
            if s in {"up_for_reschedule", "running"} and t.startswith("wait_for")
        )
        print(f"   {dag_id}: waiting on {len(waiting)} sensors, e.g. {waiting[:2]}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("backfill")
    b.add_argument("--start", required=True)
    b.add_argument("--end", required=True)
    sub.add_parser("status")
    d = sub.add_parser("demo-late-data")
    d.add_argument("--hold-seconds", type=int, default=150)
    args = parser.parse_args()
    if args.command == "backfill":
        sys.exit(backfill(args.start, args.end))
    if args.command == "status":
        sys.exit(status())
    sys.exit(demo_late_data(args.hold_seconds))


if __name__ == "__main__":
    main()
