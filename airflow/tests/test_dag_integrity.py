"""DAG integrity tests. They need Airflow, so they run in the Airflow image (`make airflow-test`)
and are skipped by the host's `make test`.

Checks:
- every DAG file imports without errors, and no DAG has a cycle;
- the expected DAGs exist and follow growth_<domain>_<purpose>;
- every dbt model/seed has exactly one task, in the DAG named by its tag, using the
  DuckDB pool;
- every cross-DAG ref in the manifest has a sensor on the right upstream task, upstream
  of every consumer, and that upstream task exists;
- every source read has a sensor on an existing publish_<connector> task;
- the checked-in simplified manifest matches dbt/target/manifest.json.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk", reason="needs Airflow: run `make airflow-test`")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402
from flywheel.config import (  # noqa: E402
    ANALYSIS_DAG_IDS,
    DUCKDB_POOL,
    FLYWHEEL_HOME,
    MANIFEST_PATH,
    load_producers,
)
from flywheel.manifest import Manifest  # noqa: E402

DAG_ID_PATTERN = re.compile(
    r"^growth_(acquisition|conversion|retention|experimentation)_(ingestion|transformations|analysis)$"
)


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(FLYWHEEL_HOME / "airflow" / "dags"))


@pytest.fixture(scope="module")
def manifest() -> Manifest:
    return Manifest.load(MANIFEST_PATH)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_and_names(dagbag, manifest):
    producers = load_producers()
    expected = set(manifest.dag_ids()) | set(producers.ingestion_dag_ids()) | set(ANALYSIS_DAG_IDS)
    # A new dag_id tag in dbt needs its own file in airflow/dags/ (one DAG per file).
    assert set(dagbag.dag_ids) == expected
    assert len(expected) == 8
    for dag_id in dagbag.dag_ids:
        assert DAG_ID_PATTERN.match(dag_id), dag_id


def test_no_cycles(dagbag):
    for dag in dagbag.dags.values():
        dag.topological_sort()  # raises on a cycle


def test_every_dbt_node_has_one_task_in_its_dag(dagbag, manifest):
    for dag_id in manifest.dag_ids():
        dag = dagbag.dags[dag_id]
        for node in manifest.owned(dag_id):
            task = dag.get_task(node.task_id)
            assert task.pool == DUCKDB_POOL, f"{dag_id}.{node.task_id} must use the DuckDB pool"


def test_every_cross_dag_ref_has_a_sensor(dagbag, manifest):
    checked = 0
    for dag_id in manifest.dag_ids():
        dag = dagbag.dags[dag_id]
        for ref in manifest.cross_dag_refs(dag_id):
            sensor = dag.get_task(f"wait_for_{ref.upstream_task_id}")
            assert sensor.external_dag_id == ref.upstream_dag_id
            assert sensor.external_task_id == ref.upstream_task_id
            assert sensor.mode == "reschedule"
            for consumer in ref.consumers:
                assert consumer in sensor.downstream_task_ids
            # the task we wait for exists in the other DAG
            dagbag.dags[ref.upstream_dag_id].get_task(ref.upstream_task_id)
            checked += 1
    assert checked > 0  # the project does have cross-DAG refs


def test_every_source_has_a_sensor_on_its_publish_task(dagbag, manifest):
    producers = load_producers()
    for dag_id in manifest.dag_ids():
        dag = dagbag.dags[dag_id]
        for dep in manifest.source_dependencies(dag_id):
            producer = producers.sources[dep.source_key]
            sensor = dag.get_task(f"wait_for_{producer.publish_task_id}")
            assert sensor.external_dag_id == producer.dag_id
            assert set(dep.consumers) <= sensor.downstream_task_ids
            dagbag.dags[producer.dag_id].get_task(producer.publish_task_id)


def test_simplified_manifest_is_up_to_date():
    if not (FLYWHEEL_HOME / "dbt" / "target" / "manifest.json").exists():
        pytest.skip("no dbt/target/manifest.json (run make dbt)")
    script = Path(FLYWHEEL_HOME) / "scripts" / "simplify_manifest.py"
    result = subprocess.run(
        [sys.executable, str(script), "--check"], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_experiment_analysis_waits_for_the_experimentation_marts(dagbag):
    dag = dagbag.dags["growth_experimentation_analysis"]
    sensor = dag.task_dict["wait_for_fct_experiment_visitor_outcomes_model_build"]
    assert sensor.external_dag_id == "growth_experimentation_transformations"
    upstream = dagbag.dags[sensor.external_dag_id]
    assert sensor.external_task_id in upstream.task_dict
    assert "analyse_rank_v2" in sensor.downstream_task_ids
