"""Shared fixtures: generate the default dataset once per test session."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest

from generator.config import GeneratorConfig, load_config
from generator.generate import generate
from generator.writer import write_all


@pytest.fixture(scope="session")
def cfg() -> GeneratorConfig:
    return load_config()


@pytest.fixture(scope="session")
def tables(cfg: GeneratorConfig) -> dict[str, pa.Table]:
    """The full default dataset, in memory (a few seconds)."""
    return generate(cfg)


@pytest.fixture(scope="session")
def landing_root(cfg: GeneratorConfig, tables: dict[str, pa.Table], tmp_path_factory) -> Path:
    """The same dataset written to a temporary data/ folder."""
    root = tmp_path_factory.mktemp("data")
    write_all(tables, cfg, root)
    return root
