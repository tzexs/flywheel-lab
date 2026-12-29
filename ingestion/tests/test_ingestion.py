"""Ingestion tests on a small generated dataset in a temporary data folder."""

from __future__ import annotations

import json
from datetime import date

import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable
from fastapi.testclient import TestClient
from pydantic import ValidationError

from generator.config import load_config
from generator.generate import generate
from generator.writer import write_all
from ingestion.connectors.ads import (
    GoogleAdsCampaignMetrics,
    GoogleCampaignMetricsRow,
    MetaAdsInsights,
)
from ingestion.connectors.landing import LandingDailyFiles, MissingLandingFile
from ingestion.mock_ads_api.app import GOOGLE_CUSTOMER_ID, META_ACCOUNT_ID, create_app
from ingestion.registry import select


def read_delta(path: str):
    return DeltaTable(path).to_pyarrow_dataset().to_table()


SMALL = {"volumes": {"visitors": 1500, "activities": 600, "campaigns_per_platform": 4}, "days": 30}
START, END = date(2026, 9, 1), date(2026, 9, 30)


@pytest.fixture(scope="module")
def small_world(tmp_path_factory):
    cfg = load_config(
        **SMALL,
        experiment={
            **load_config().experiment.model_dump(),
            "start_date": "2026-09-10",
            "end_date": "2026-09-25",
        },
        currency_mixup={"week_start": "2026-09-14", "week_end": "2026-09-20", "usd_share": 0.4},
        late_arrival={**load_config().late_arrival.model_dump(), "date": "2026-09-20"},
    )
    root = tmp_path_factory.mktemp("data")
    write_all(generate(cfg), cfg, root)
    return root


@pytest.fixture
def data_dir(small_world, tmp_path, monkeypatch):
    """A fresh copy of the landing zone per test, so bronze/state start empty."""
    import shutil

    shutil.copytree(small_world, tmp_path / "data")
    monkeypatch.setenv("FLYWHEEL_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.delenv("MOCK_ADS_API_URL", raising=False)
    return tmp_path / "data"


# --- mock Ads API --------------------------------------------------------------------


def test_google_pagination_returns_every_row_once(data_dir):
    client = TestClient(create_app())
    path = f"/google-ads/v18/customers/{GOOGLE_CUSTOMER_ID}/campaign-metrics"
    params = {"start_date": START.isoformat(), "end_date": END.isoformat(), "page_size": 7}
    seen, pages = [], 0
    while True:
        body = client.get(path, params=params).json()
        seen += [(r["segments"]["date"], r["campaign"]["id"]) for r in body["results"]]
        pages += 1
        if not body["next_page_token"]:
            break
        params["page_token"] = body["next_page_token"]

    spend = pq.read_table(data_dir / "mock_ads_api" / "ad_spend_daily.parquet")
    expected = sum(1 for c in spend.column("campaign_id").to_pylist() if c.startswith("gads_"))
    assert pages > 1
    assert len(seen) == len(set(seen)) == expected


def test_meta_insights_look_like_the_real_api(data_dir):
    client = TestClient(create_app())
    body = client.get(
        f"/meta-ads/v21.0/{META_ACCOUNT_ID}/insights",
        params={"time_range": json.dumps({"since": "2026-09-01", "until": "2026-09-01"})},
    ).json()
    row = body["data"][0]
    assert isinstance(row["spend"], str) and isinstance(row["impressions"], str)
    assert row["date_start"] == "2026-09-01"


def test_unknown_account_is_a_404(data_dir):
    client = TestClient(create_app())
    assert client.get("/meta-ads/v21.0/act_000/campaigns").status_code == 404


# --- validation ----------------------------------------------------------------------


def test_bad_api_rows_fail_validation():
    row = {
        "campaign": {"id": "gads_1001"},
        "segments": {"date": "2026-09-01"},
        "metrics": {"impressions": "10", "clicks": "1", "cost_micros": "not-a-number"},
        "customer": {"currency_code": "EUR"},
    }
    with pytest.raises(ValidationError):
        GoogleCampaignMetricsRow.model_validate(row)


# --- connectors -> Delta bronze ------------------------------------------------------


def test_ads_connectors_load_all_rows_including_orphans(data_dir):
    google = GoogleAdsCampaignMetrics().run(START, END)
    meta = MetaAdsInsights().run(START, END)
    spend = pq.read_table(data_dir / "mock_ads_api" / "ad_spend_daily.parquet")
    assert google.rows + meta.rows == spend.num_rows

    bronze = read_delta(str(data_dir / "lake" / "bronze" / "google_ads_campaign_metrics"))
    assert {"_loaded_at", "_source", "_batch_id"} <= set(bronze.column_names)
    assert "gads_1999" in bronze.column("campaign_id").to_pylist()  # P3 orphan made it to bronze


def test_reloading_a_day_replaces_it_instead_of_duplicating(data_dir):
    connector = LandingDailyFiles("bookings", "product_bookings")
    connector.run(START, END)
    path = str(data_dir / "lake" / "bronze" / "product_bookings")
    before = read_delta(path)

    connector.run(date(2026, 9, 15), date(2026, 9, 15), use_state=False, batch_id="rerun")
    after = read_delta(path)

    assert after.num_rows == before.num_rows
    rerun_days = set(
        after.filter(pc.equal(after.column("_batch_id"), "rerun")).column("event_date").to_pylist()
    )
    assert rerun_days == {date(2026, 9, 15)}


def test_state_makes_the_second_run_a_no_op(data_dir):
    connector = LandingDailyFiles("clicks", "product_clicks")
    first = connector.run(START, END)
    second = connector.run(START, END)
    assert not first.skipped and second.skipped
    state = json.loads((data_dir / "state" / "product_clicks.json").read_text())
    assert state["last_loaded_date"] == END.isoformat()


def test_missing_landing_file_fails_loudly(data_dir):
    (data_dir / "landing" / "sessions" / "date=2026-09-20" / "part-0.parquet").unlink()
    with pytest.raises(MissingLandingFile):
        LandingDailyFiles("sessions", "product_sessions").run(START, END)


def test_all_connectors_run_end_to_end(data_dir):
    results = [c.run(START, END) for c in select("all")]
    assert len(results) == 11
    assert all(r.rows > 0 for r in results)
