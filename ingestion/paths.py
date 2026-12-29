"""Where data lives. Override the root with FLYWHEEL_DATA_DIR (used by Docker/Airflow)."""

from __future__ import annotations

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def data_dir() -> Path:
    return Path(os.environ.get("FLYWHEEL_DATA_DIR", REPO_ROOT / "data"))


def landing_dir() -> Path:
    return data_dir() / "landing"


def mock_ads_dir() -> Path:
    return data_dir() / "mock_ads_api"


def bronze_dir() -> Path:
    return data_dir() / "lake" / "bronze"


def state_dir() -> Path:
    """One state folder per engine: a local load must not mark Databricks as up to date."""
    if os.environ.get("FLYWHEEL_ENGINE", "duckdb").lower() == "databricks":
        return data_dir() / "state_databricks"
    return data_dir() / "state"
