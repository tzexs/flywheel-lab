"""Each planted problem (P1-P5, listed in README.md) is asserted here.

If one of these fails after a config change, the downstream demo (dbt test
failures, alerts, experiment verdicts, Spark skew) will not show the problem.
"""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, date, datetime, timedelta

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import statsmodels.api as sm

from generator.bookings import load_usd_to_eur
from generator.catalog import orphan_campaign_ids
from generator.metrics import ndcg_at_k
from generator.writer import PRODUCT_EVENT_SOURCES

# --- P1: clustered vs naive standard errors ------------------------------------------


def _experiment_ndcg(tables: dict[str, pa.Table]) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Request-level NDCG@10, treatment flag and visitor cluster ids for rank_v2."""
    sr = tables["search_requests"].filter(pc.equal(pc.field("experiment_id"), "rank_v2"))
    ndcg = ndcg_at_k(np.array(sr.column("relevance_labels").to_pylist()))
    treatment = (np.array(sr.column("variant").to_pylist()) == "B").astype(float)
    clusters = np.unique(np.array(sr.column("visitor_id").to_pylist()), return_inverse=True)[1]
    return ndcg, treatment, clusters


def test_p1_naive_se_significant_but_clustered_se_not(tables):
    """Naive OLS says 'ship', visitor-clustered OLS says 'not enough evidence'."""
    y, treatment, clusters = _experiment_ndcg(tables)
    X = sm.add_constant(treatment)
    naive = sm.OLS(y, X).fit()
    clustered = sm.OLS(y, X).fit(cov_type="cluster", cov_kwds={"groups": clusters})

    assert naive.params[1] > 0, "variant B should have a (small) positive NDCG lift"
    assert naive.pvalues[1] < 0.05
    assert clustered.pvalues[1] > 0.05
    # Same point estimate, very different uncertainty.
    assert clustered.bse[1] > 3 * naive.bse[1]


def test_p1_requests_per_visitor_are_heavy_tailed(tables):
    counts = np.array(
        list(Counter(tables["search_requests"].column("visitor_id").to_pylist()).values())
    )
    top_1pct = np.sort(counts)[::-1][: max(1, len(counts) // 100)]
    assert np.median(counts) <= 5
    assert counts.max() >= 50 * np.median(counts)
    assert top_1pct.sum() / counts.sum() > 0.15, (
        "top 1% of visitors should own a big share of requests"
    )


def test_p1_variant_is_a_property_of_the_visitor(tables):
    sr = tables["search_requests"].filter(pc.is_valid(pc.field("variant")))
    pairs = set(
        zip(sr.column("visitor_id").to_pylist(), sr.column("variant").to_pylist(), strict=True)
    )
    visitors = [v for v, _ in pairs]
    assert len(visitors) == len(set(visitors)), "a visitor must never see both variants"


# --- P2: Rome dominates search requests ----------------------------------------------


def test_p2_rome_has_a_huge_share_of_search_requests(tables):
    counts = Counter(tables["search_requests"].column("destination").to_pylist())
    total = sum(counts.values())
    (top, top_n), (_, second_n) = counts.most_common(2)
    assert top == "Rome"
    assert top_n / total > 0.40
    assert top_n > 5 * second_n


# --- P3: ad spend rows with unknown campaign_id --------------------------------------


def test_p3_about_two_percent_of_ad_spend_rows_are_orphans(tables):
    spend = tables["ad_spend_daily"]
    known = set(tables["campaigns"].column("campaign_id").to_pylist())
    campaign_ids = spend.column("campaign_id").to_pylist()
    orphans = [c for c in campaign_ids if c not in known]

    assert 0.015 <= len(orphans) / len(campaign_ids) <= 0.025
    assert set(orphans) == set(orphan_campaign_ids())
    keys = list(zip(spend.column("date").to_pylist(), campaign_ids, strict=True))
    assert len(keys) == len(set(keys)), "(date, campaign_id) must stay unique"


# --- P4: product events for one date land late ---------------------------------------


def test_p4_product_events_for_one_date_land_after_the_scheduled_run(cfg, landing_root):
    manifest = json.loads((landing_root / "landing" / "_arrivals.json").read_text())
    late_day = cfg.late_arrival.date
    run_hour = manifest["scheduled_run_hour_utc"]

    for source, arrivals in manifest["arrivals"].items():
        assert len(arrivals) == cfg.days
        for day_str, arrival_str in arrivals.items():
            day = date.fromisoformat(day_str)
            arrival = datetime.fromisoformat(arrival_str)
            next_day = day + timedelta(days=1)
            # The daily run for day D starts at `run_hour` on D+1.
            scheduled_run = datetime(
                next_day.year, next_day.month, next_day.day, run_hour, tzinfo=UTC
            )
            if source in PRODUCT_EVENT_SOURCES and day == late_day:
                assert arrival > scheduled_run, f"{source} {day} should land after the run"
                assert arrival.date() == next_day
            else:
                assert arrival < scheduled_run, f"{source} {day} should land before the run"

    # The late day still has real data (it is late, not missing).
    path = landing_root / "landing" / "search_requests" / f"date={late_day}" / "part-0.parquet"
    assert path.exists() and path.stat().st_size > 0


# --- P5: mixed EUR/USD bookings in one week ------------------------------------------


def test_p5_usd_bookings_only_in_the_mixup_week(cfg, tables):
    b = tables["bookings"]
    days = pc.cast(b.column("ts"), pa.date32()).to_pylist()
    currency = b.column("currency").to_pylist()
    week = (cfg.currency_mixup.week_start, cfg.currency_mixup.week_end)

    in_week = Counter(c for d, c in zip(days, currency, strict=True) if week[0] <= d <= week[1])
    out_of_week = Counter(
        c for d, c in zip(days, currency, strict=True) if not week[0] <= d <= week[1]
    )
    assert set(out_of_week) == {"EUR"}
    assert in_week["USD"] > 0 and in_week["EUR"] > 0
    assert 0.25 < in_week["USD"] / sum(in_week.values()) < 0.55


def test_p5_usd_amounts_convert_back_to_eur_prices_with_the_fx_seed(tables):
    """USD gmv x seed rate = activity price x participants (an integer 1..4)."""
    b = tables["bookings"].filter(pc.equal(pc.field("currency"), "USD"))
    prices = dict(
        zip(
            tables["activities"].column("activity_id").to_pylist(),
            tables["activities"].column("price_eur").to_pylist(),
            strict=True,
        )
    )
    rates = load_usd_to_eur()
    days = pc.cast(b.column("ts"), pa.date32()).to_pylist()
    for gmv_usd, activity_id, day in zip(
        b.column("gmv_eur").to_pylist(), b.column("activity_id").to_pylist(), days, strict=True
    ):
        participants = gmv_usd * rates[day] / prices[activity_id]
        assert abs(participants - round(participants)) < 0.01
        assert 1 <= round(participants) <= 4
