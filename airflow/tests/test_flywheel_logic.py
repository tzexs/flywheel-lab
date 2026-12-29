"""Unit tests for the Airflow-free parts of the flywheel plugin (run on the host by `make test`)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from flywheel import alerts
from flywheel.config import ANALYSIS_DAG_IDS, MANIFEST_PATH, load_producers, load_slos
from flywheel.dbt_results import problems, problems_in_run, run_dir
from flywheel.manifest import Manifest
from flywheel.slo import evaluate_slo


def tiny_manifest() -> Manifest:
    """conversion owns stg + fct; acquisition refs fct and a seed owned by conversion."""

    def node(name, kind, dag, deps=()):
        return {
            "name": name,
            "resource_type": kind,
            "tags": [f"dag_id:{dag}"] if dag else [],
            "depends_on": {"nodes": list(deps)},
        }

    return Manifest(
        {
            "metadata": {"project_name": "p"},
            "nodes": {
                "seed.p.fx": node("fx", "seed", "conv"),
                "model.p.stg_b": node(
                    "stg_b", "model", "conv", ["source.p.product.bookings", "seed.p.fx"]
                ),
                "model.p.fct_b": node("fct_b", "model", "conv", ["model.p.stg_b"]),
                "model.p.attr": node("attr", "model", "acq", ["model.p.fct_b", "model.p.spend"]),
                "model.p.spend": node("spend", "model", "acq", ["seed.p.fx"]),
                "model.p.cpa": node("cpa", "model", "acq", ["model.p.fct_b"]),
                "test.p.t1": node("t1", "test", None, ["model.p.fct_b"]),
            },
            "sources": {
                "source.p.product.bookings": {"name": "bookings", "source_name": "product"}
            },
        }
    )


# --- manifest ----------------------------------------------------------------------------
def test_owned_nodes_and_task_ids():
    m = tiny_manifest()
    assert m.dag_ids() == ["acq", "conv"]
    assert [n.task_id for n in m.owned("conv")] == [
        "fct_b_model_build",
        "fx_seed_build",
        "stg_b_model_build",
    ]


def test_source_dependencies_point_at_consumers():
    deps = tiny_manifest().source_dependencies("conv")
    assert [(d.source_key, d.consumers) for d in deps] == [
        ("product.bookings", ("stg_b_model_build",))
    ]


def test_cross_dag_refs_are_deduplicated_per_upstream_task():
    refs = tiny_manifest().cross_dag_refs("acq")
    # fct_b is needed by attr and cpa: one sensor, two consumers
    assert [(r.upstream_dag_id, r.upstream_task_id, r.consumers) for r in refs] == [
        ("conv", "fct_b_model_build", ("attr_model_build", "cpa_model_build")),
        ("conv", "fx_seed_build", ("spend_model_build",)),
    ]
    assert tiny_manifest().cross_dag_refs("conv") == []  # same-DAG deps are not sensors


def test_real_manifest_every_buildable_node_has_a_dag_and_every_source_a_producer():
    m = Manifest.load(MANIFEST_PATH)
    assert m.untagged() == [], "untagged models would never run in Airflow"
    producers = load_producers()
    read = {key for dag in m.dag_ids() for key in m.sources_read(dag)}
    assert read <= set(producers.sources), f"no producer for {read - set(producers.sources)}"
    every_dag = set(m.dag_ids()) | set(producers.ingestion_dag_ids()) | set(ANALYSIS_DAG_IDS)
    assert every_dag == set(load_slos()), "every DAG needs an SLO"


# --- SLO ---------------------------------------------------------------------------------
NOV21_03 = datetime(2026, 11, 21, 3, tzinfo=UTC)


def test_each_wait_outlasts_the_one_before_it():
    """Sensors wait in a chain, all starting at 03:00. Each must outlast the previous one
    plus time to do the work, or it gives up just as its input arrives (the P4 day:
    files land at 11:00, and a 480-minute cross-DAG sensor expired at 11:00)."""
    cfg = load_producers()
    margin = 30  # minutes to load + publish a file, or to build the upstream models
    landing_sources = [p for p in cfg.sources.values() if p.landing]
    assert landing_sources
    for p in landing_sources:  # file lands -> load -> publish_ -> transformation sensor
        assert p.timeout_minutes >= cfg.landing_timeout_minutes + margin, p.source_key
    longest_source_wait = max(p.timeout_minutes for p in cfg.sources.values())
    assert cfg.ref_timeout_minutes >= longest_source_wait + margin  # upstream DAG builds
    p4_landing_minutes = 8 * 60  # 03:00 -> 11:00
    assert cfg.ref_timeout_minutes > p4_landing_minutes + margin


def test_scheduled_run_deadline_is_measured_from_the_schedule():
    late = evaluate_slo(
        run_type="scheduled",
        slo_minutes=45,
        data_interval_end=NOV21_03,
        run_started_at=NOV21_03,
        finished_at=NOV21_03 + timedelta(hours=8),
    )
    assert late.missed and late.deadline == NOV21_03 + timedelta(minutes=45)
    on_time = evaluate_slo(
        run_type="scheduled",
        slo_minutes=45,
        data_interval_end=NOV21_03,
        run_started_at=NOV21_03,
        finished_at=NOV21_03 + timedelta(minutes=30),
    )
    assert not on_time.missed


def test_manual_run_uses_start_time_and_conf_override():
    started = datetime(2026, 12, 19, 8, tzinfo=UTC)
    verdict = evaluate_slo(
        run_type="manual",
        slo_minutes=45,
        data_interval_end=NOV21_03,
        run_started_at=started,
        finished_at=started + timedelta(minutes=3),
        conf_override_minutes=2,
    )
    assert verdict.missed and "2 min after run start" in verdict.reason


def test_backfills_are_not_checked():
    verdict = evaluate_slo(
        run_type="backfill",
        slo_minutes=45,
        data_interval_end=NOV21_03,
        run_started_at=NOV21_03,
        finished_at=NOV21_03 + timedelta(days=30),
    )
    assert not verdict.checked and not verdict.missed


# --- dbt results and alerts -------------------------------------------------------------
RUN_RESULTS = {
    "results": [
        {"unique_id": "model.p.fct_b", "status": "success", "failures": None, "message": "OK"},
        {"unique_id": "test.p.orphans", "status": "warn", "failures": 44, "message": "Got 44"},
        {"unique_id": "test.p.not_null", "status": "fail", "failures": 3, "message": "Got 3"},
    ]
}


def test_problems_keeps_warn_and_fail_only():
    found = problems(RUN_RESULTS)
    assert [(p["kind"], p["node"], p["failures"]) for p in found] == [
        ("dbt_test_warn", "test.p.orphans", 44),
        ("dbt_test_error", "test.p.not_null", 3),
    ]


def test_problems_in_run_reads_every_task_file(tmp_path):
    folder = run_dir("growth_x", "manual__2026-11-20T03:00:00+00:00", root=tmp_path)
    folder.mkdir(parents=True)
    assert ":" not in folder.name and "+" not in folder.name
    (folder / "a_build.json").write_text(json.dumps(RUN_RESULTS))
    (folder / "b_build.json").write_text(json.dumps({"results": []}))
    # the same two-parent test also ran in another task: still one alert per test
    (folder / "c_build.json").write_text(json.dumps(RUN_RESULTS))
    found = problems_in_run("growth_x", "manual__2026-11-20T03:00:00+00:00", root=tmp_path)
    assert len(found) == 2


def test_send_alert_appends_a_json_line_and_skips_slack_without_webhook(tmp_path, monkeypatch):
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    target = tmp_path / "alerts.jsonl"
    alerts.send_alert("slo_miss", "growth_x", "run1", "late", {"a": 1}, alerts_file=target)
    alerts.send_alert("task_failed", "growth_x", "run1", "boom", alerts_file=target)
    lines = [json.loads(line) for line in target.read_text().splitlines()]
    assert [line["kind"] for line in lines] == ["slo_miss", "task_failed"]
    assert lines[0]["details"] == {"a": 1}
