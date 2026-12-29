"""Bookings, including the mixed-currency week (P5)."""

from __future__ import annotations

import csv
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pyarrow as pa

from generator.common import (
    US_PER_DAY,
    US_PER_MINUTE,
    day_to_us,
    make_ids,
    rng_for,
    ts_array,
    us_to_day_index,
)
from generator.config import GeneratorConfig
from generator.search import ClickState
from generator.visitors import VisitorState

FX_SEED_PATH = Path(__file__).resolve().parents[1] / "dbt" / "seeds" / "fx_rates.csv"


def load_usd_to_eur(path: Path = FX_SEED_PATH) -> dict[date, float]:
    """USD->EUR rate per day from the dbt seed (single source of truth for FX)."""
    with path.open() as f:
        return {
            date.fromisoformat(r["rate_date"]): float(r["rate"])
            for r in csv.DictReader(f)
            if r["from_currency"] == "USD" and r["to_currency"] == "EUR"
        }


def make_bookings(
    cfg: GeneratorConfig,
    visitors: VisitorState,
    activities: pa.Table,
    search_requests: pa.Table,
    clicks: ClickState,
) -> pa.Table:
    rng = rng_for(cfg.seed, "bookings")
    bc = cfg.bookings
    window_end = day_to_us(cfg.start_date) + cfg.days * US_PER_DAY
    act_dest = np.array(activities.column("destination").to_pylist(), dtype=object)
    prices = activities.column("price_eur").to_numpy()

    # --- bookings that come from a search click ----------------------------------------
    book_prob = np.array(bc.book_prob_by_relevance)[clicks.relevance]
    booked = rng.random(len(book_prob)) < book_prob
    s_visitor = clicks.visitor_idx[booked]
    s_activity = clicks.activity_idx[booked]
    s_request = clicks.request_idx[booked]
    s_ts = clicks.ts_us[booked] + rng.integers(1 * US_PER_MINUTE, 60 * US_PER_MINUTE, booked.sum())

    # --- bookings with no search request (e.g. app deep links) -------------------------
    n_direct = int(
        round(len(s_visitor) * bc.non_search_bookings_share / (1 - bc.non_search_bookings_share))
    )
    d_session = rng.integers(0, len(visitors.session_ids), n_direct)
    d_visitor = visitors.session_visitor_idx[d_session]
    d_ts = visitors.session_start_us[d_session] + rng.integers(
        1 * US_PER_MINUTE, 60 * US_PER_MINUTE, n_direct
    )
    d_activity = np.empty(n_direct, dtype=np.int64)
    for dest in np.unique(visitors.preferred_destination[d_visitor]):
        rows = np.flatnonzero(visitors.preferred_destination[d_visitor] == dest)
        pool = np.flatnonzero(act_dest == dest)
        d_activity[rows] = pool[rng.integers(0, len(pool), len(rows))]

    # --- combine, sort by time ---------------------------------------------------------
    visitor_idx = np.concatenate([s_visitor, d_visitor])
    activity_idx = np.concatenate([s_activity, d_activity])
    request_idx = np.concatenate([s_request, np.full(n_direct, -1)])  # -1 = no request
    ts = np.minimum(np.concatenate([s_ts, d_ts]), window_end - 1)
    by_time = np.argsort(ts, kind="stable")
    visitor_idx, activity_idx, request_idx, ts = (
        a[by_time] for a in (visitor_idx, activity_idx, request_idx, ts)
    )
    n = len(ts)

    participants = 1 + rng.binomial(3, 0.35, n)
    gmv_eur = prices[activity_idx] * participants
    take_rate = rng.uniform(bc.take_rate_min, bc.take_rate_max, n)
    net_eur = gmv_eur * take_rate

    # --- P5: in one week, some bookings are recorded in USD ----------------------------
    # The amounts are in USD but the columns are still called *_eur: a classic
    # upstream bug that staging must fix using the `currency` column.
    day_idx = us_to_day_index(ts, cfg.start_date)
    mix_from = (cfg.currency_mixup.week_start - cfg.start_date).days
    mix_to = (cfg.currency_mixup.week_end - cfg.start_date).days
    is_usd = (
        (day_idx >= mix_from) & (day_idx <= mix_to) & (rng.random(n) < cfg.currency_mixup.usd_share)
    )
    usd_to_eur = load_usd_to_eur()
    rate_by_day = np.array(
        [usd_to_eur[cfg.start_date + timedelta(days=i)] for i in range(cfg.days)]
    )
    rate = np.where(is_usd, rate_by_day[day_idx], 1.0)
    gmv_recorded = np.round(gmv_eur / rate, 2)
    net_recorded = np.round(net_eur / rate, 2)

    request_ids = np.array(search_requests.column("request_id").to_pylist(), dtype=object)
    activity_ids = activities.column("activity_id").to_numpy(zero_copy_only=False)
    return pa.table(
        {
            "booking_id": make_ids("bk_", n),
            "visitor_id": visitors.visitor_ids[visitor_idx],
            "request_id": pa.array(
                np.where(request_idx >= 0, request_ids[np.maximum(request_idx, 0)], None),
                type=pa.string(),
            ),
            "activity_id": activity_ids[activity_idx],
            "ts": ts_array(ts),
            "gmv_eur": gmv_recorded,
            "net_revenue_eur": net_recorded,
            "currency": np.where(is_usd, "USD", "EUR").astype(object),
        }
    )
