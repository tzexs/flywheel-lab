"""Paths and YAML config shared by the DAG files and the flywheel plugin (no Airflow import).

The repo is mounted in the containers at the same absolute path as on the host
(FLYWHEEL_HOME), so paths written into DuckDB views work on both sides (ADR 0011).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import yaml

FLYWHEEL_HOME = Path(os.environ.get("FLYWHEEL_HOME", Path(__file__).resolve().parents[3]))
DATA_DIR = Path(os.environ.get("FLYWHEEL_DATA_DIR", FLYWHEEL_HOME / "data"))
DBT_PROJECT_DIR = FLYWHEEL_HOME / "dbt"
INCLUDE_DIR = FLYWHEEL_HOME / "airflow" / "include"
MANIFEST_PATH = INCLUDE_DIR / "manifest" / "manifest_simplified.json"
LOGS_DIR = FLYWHEEL_HOME / "logs"
ALERTS_FILE = LOGS_DIR / "alerts.jsonl"
DBT_RESULTS_DIR = LOGS_DIR / "dbt_runs"

# The project's own virtualenv inside the Airflow image (dbt, deltalake, duckdb pinned by
# uv.lock). Airflow itself lives in another environment: their pins conflict (ADR 0011).
PROJECT_PYTHON = os.environ.get("FLYWHEEL_PYTHON", "/opt/flywheel-venv/bin/python")
DBT_EXECUTABLE = os.environ.get("FLYWHEEL_DBT", "/opt/flywheel-venv/bin/dbt")

DUCKDB_POOL = "duckdb_warehouse"  # 1 slot: DuckDB allows one writer per file

# Phase 8 (ADR 0020): FLYWHEEL_DBT_TARGET=databricks_sp in .env points every dbt task at the
# Databricks SQL warehouse (service-principal auth, no browser in a container). The
# warehouse handles concurrent writers, so the one-slot pool is not needed there.
DBT_TARGET = os.environ.get("FLYWHEEL_DBT_TARGET", "prod")
ON_DATABRICKS = DBT_TARGET.startswith("databricks")
DBT_POOL = "default_pool" if ON_DATABRICKS else DUCKDB_POOL

# DAGs that are neither ingestion nor dbt: one file each in airflow/dags/.
ANALYSIS_DAG_IDS = ["growth_experimentation_analysis"]  # M4: PySpark, after the dbt DAG


@dataclass(frozen=True)
class SourceProducer:
    source_key: str  # "product.bookings"
    dag_id: str  # "growth_conversion_ingestion"
    connector: str  # "product_bookings"
    landing: str | None  # "bookings" -> data/landing/bookings/date=<ds>/
    timeout_minutes: int
    poke_interval_seconds: int

    @property
    def publish_task_id(self) -> str:
        return f"publish_{self.connector}"


@dataclass(frozen=True)
class ProducersConfig:
    sources: dict[str, SourceProducer]
    landing_timeout_minutes: int
    ref_timeout_minutes: int
    ref_poke_interval_seconds: int

    def for_dag(self, dag_id: str) -> list[SourceProducer]:
        return [p for p in self.sources.values() if p.dag_id == dag_id]

    def ingestion_dag_ids(self) -> list[str]:
        return sorted({p.dag_id for p in self.sources.values()})


def load_producers(path: Path = INCLUDE_DIR / "source_producers.yml") -> ProducersConfig:
    raw = yaml.safe_load(Path(path).read_text())
    defaults = raw["defaults"]
    sources = {
        key: SourceProducer(
            source_key=key,
            dag_id=cfg["dag_id"],
            connector=cfg["connector"],
            landing=cfg.get("landing"),
            timeout_minutes=cfg.get("timeout_minutes", defaults["timeout_minutes"]),
            poke_interval_seconds=cfg.get(
                "poke_interval_seconds", defaults["poke_interval_seconds"]
            ),
        )
        for key, cfg in raw["sources"].items()
    }
    return ProducersConfig(
        sources=sources,
        landing_timeout_minutes=defaults["landing_timeout_minutes"],
        ref_timeout_minutes=raw["cross_dag_refs"]["timeout_minutes"],
        ref_poke_interval_seconds=raw["cross_dag_refs"]["poke_interval_seconds"],
    )


def load_slos(path: Path = INCLUDE_DIR / "slos.yml") -> dict[str, int]:
    return {
        dag_id: int(minutes) for dag_id, minutes in yaml.safe_load(Path(path).read_text()).items()
    }


def data_window() -> tuple[date, date]:
    """First and last day of generated data (generator/config.yaml is the source of truth)."""
    world = yaml.safe_load((FLYWHEEL_HOME / "generator" / "config.yaml").read_text())
    start = date.fromisoformat(str(world["start_date"]))
    return start, start + timedelta(days=int(world["days"]) - 1)
