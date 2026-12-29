"""Structural tests: determinism, landing layout, referential integrity, NDCG."""

from __future__ import annotations

from datetime import timedelta

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from generator.config import load_config
from generator.generate import generate
from generator.metrics import ndcg_at_k
from generator.writer import DAILY_SOURCES, partition_path

SMALL = {"volumes": {"visitors": 2000, "activities": 600, "campaigns_per_platform": 4}}


def _ids(table: pa.Table, column: str) -> set:
    return set(table.column(column).drop_null().to_pylist())


# --- determinism ---------------------------------------------------------------------


def test_same_seed_gives_identical_data():
    first = generate(load_config(**SMALL))
    second = generate(load_config(**SMALL))
    for name in first:
        assert first[name].equals(second[name]), name


def test_different_seed_gives_different_data():
    a = generate(load_config(**SMALL))
    b = generate(load_config(seed=7, **SMALL))
    assert not a["search_requests"].equals(b["search_requests"])


# --- landing zone layout -------------------------------------------------------------


@pytest.mark.parametrize("source", list(DAILY_SOURCES))
def test_every_day_has_one_file_with_matching_dates(cfg, landing_root, source):
    ts_column = DAILY_SOURCES[source]
    for i in range(cfg.days):
        day = cfg.start_date + timedelta(days=i)
        path = partition_path(landing_root, source, day)
        assert path.exists(), path
        days = set(pc.cast(pq.read_table(path).column(ts_column), pa.date32()).to_pylist())
        assert days <= {day}, f"{path} contains rows from {days}"


def test_snapshots_and_mock_ads_data_exist(landing_root):
    assert (landing_root / "landing" / "activities" / "snapshot.parquet").exists()
    assert (landing_root / "mock_ads_api" / "campaigns.parquet").exists()
    assert (landing_root / "mock_ads_api" / "ad_spend_daily.parquet").exists()


def test_written_rows_match_in_memory_rows(tables, landing_root):
    for source in DAILY_SOURCES:
        written = pq.ParquetDataset(landing_root / "landing" / source).read()
        assert written.num_rows == tables[source].num_rows, source


# --- referential integrity (everything except the planted P3 orphans) ---------------


def test_foreign_keys_resolve(tables):
    visitors = _ids(tables["visitors"], "visitor_id")
    sessions = _ids(tables["sessions"], "session_id")
    requests = _ids(tables["search_requests"], "request_id")
    activities = _ids(tables["activities"], "activity_id")
    campaigns = _ids(tables["campaigns"], "campaign_id")

    assert _ids(tables["sessions"], "visitor_id") <= visitors
    assert _ids(tables["search_requests"], "visitor_id") <= visitors
    assert _ids(tables["search_requests"], "session_id") <= sessions
    assert _ids(tables["clicks"], "request_id") <= requests
    assert _ids(tables["clicks"], "activity_id") <= activities
    assert _ids(tables["bookings"], "visitor_id") <= visitors
    assert _ids(tables["bookings"], "request_id") <= requests
    assert _ids(tables["bookings"], "activity_id") <= activities
    assert _ids(tables["crm_emails"], "visitor_id") <= visitors
    assert _ids(tables["visitors"], "campaign_id") <= campaigns
    assert _ids(tables["sessions"], "campaign_id") <= campaigns


@pytest.mark.parametrize(
    ("table", "key"),
    [
        ("visitors", "visitor_id"),
        ("sessions", "session_id"),
        ("search_requests", "request_id"),
        ("bookings", "booking_id"),
        ("activities", "activity_id"),
        ("campaigns", "campaign_id"),
        ("crm_emails", "email_id"),
    ],
)
def test_primary_keys_are_unique_and_not_null(tables, table, key):
    column = tables[table].column(key)
    assert column.null_count == 0
    assert len(pc.unique(column)) == len(column)


def test_events_happen_inside_the_window(cfg, tables):
    for source, ts_column in DAILY_SOURCES.items():
        days = pc.cast(tables[source].column(ts_column), pa.date32())
        assert pc.min(days).as_py() >= cfg.start_date, source
        assert pc.max(days).as_py() <= cfg.end_date, source


def test_ranking_lists_have_ten_results_with_valid_labels(tables):
    sr = tables["search_requests"]
    assert set(pc.list_value_length(sr.column("ranked_activity_ids")).to_pylist()) == {10}
    labels = pc.list_flatten(sr.column("relevance_labels"))
    assert pc.min(labels).as_py() >= 0 and pc.max(labels).as_py() <= 3


def test_experiment_fields_only_inside_the_experiment_window(cfg, tables):
    sr = tables["search_requests"]
    days = pc.cast(sr.column("ts"), pa.date32()).to_pylist()
    in_window = [cfg.experiment.start_date <= d <= cfg.experiment.end_date for d in days]
    has_experiment = sr.column("experiment_id").is_valid().to_pylist()
    assert in_window == has_experiment
    assert set(sr.column("variant").drop_null().to_pylist()) == {"A", "B"}


# --- NDCG and config validation ------------------------------------------------------


def test_ndcg_perfect_worst_and_known_value():
    perfect = [[3, 2, 1, 0]]
    reversed_ = [[0, 1, 2, 3]]
    all_zero = [[0, 0, 0, 0]]
    assert ndcg_at_k(np.array(perfect))[0] == pytest.approx(1.0)
    assert ndcg_at_k(np.array(all_zero))[0] == 0.0
    # Hand computation for [0, 1, 2, 3] with gain 2^rel - 1 and log2(pos + 1) discount:
    dcg = 0 / np.log2(2) + 1 / np.log2(3) + 3 / np.log2(4) + 7 / np.log2(5)
    idcg = 7 / np.log2(2) + 3 / np.log2(3) + 1 / np.log2(4) + 0 / np.log2(5)
    assert ndcg_at_k(np.array(reversed_))[0] == pytest.approx(dcg / idcg)


def test_config_rejects_weights_that_do_not_sum_to_one():
    with pytest.raises(ValidationError, match="must sum to 1"):
        load_config(devices={"mobile": 0.5, "desktop": 0.2})
