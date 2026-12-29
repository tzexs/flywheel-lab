"""Paid acquisition (ad spend, with orphan campaigns for P3) and CRM emails."""

from __future__ import annotations

from datetime import timedelta

import numpy as np
import pyarrow as pa

from generator.catalog import orphan_campaign_ids
from generator.common import (
    US_PER_DAY,
    US_PER_HOUR,
    day_to_us,
    make_ids,
    rng_for,
    ts_array,
)
from generator.config import GeneratorConfig
from generator.visitors import VisitorState

# Daily delivery per campaign. Sized so ROAS lands in a plausible 1-5 range.
MEAN_DAILY_IMPRESSIONS = 3000
CTR_RANGE = (0.01, 0.04)
CPC_EUR_RANGE = (0.35, 0.90)
CRM_CAMPAIGN_TYPES = ["newsletter", "abandoned_search", "destination_inspiration", "post_booking"]


def make_ad_spend_daily(cfg: GeneratorConfig, campaigns: pa.Table) -> pa.Table:
    """One row per (date, campaign), plus orphan rows for deleted campaigns (P3)."""
    rng = rng_for(cfg.seed, "ad_spend")
    campaign_ids = campaigns.column("campaign_id").to_pylist()
    days = [cfg.start_date + timedelta(days=i) for i in range(cfg.days)]

    # Real campaigns run every day.
    row_campaign = np.repeat(np.array(campaign_ids, dtype=object), cfg.days)
    row_date = np.tile(np.array(days, dtype=object), len(campaign_ids))

    # P3: add orphan rows so they make up `orphan_row_share` of all rows.
    share = cfg.ad_spend.orphan_row_share
    n_orphan = int(round(len(row_campaign) * share / (1 - share)))
    orphan_ids = orphan_campaign_ids()
    per_orphan = np.array_split(np.arange(n_orphan), len(orphan_ids))
    o_campaign, o_date = [], []
    for cid, rows in zip(orphan_ids, per_orphan, strict=True):
        day_picks = np.sort(rng.choice(cfg.days, size=len(rows), replace=False))
        o_campaign += [cid] * len(rows)
        o_date += [days[d] for d in day_picks]
    row_campaign = np.concatenate([row_campaign, np.array(o_campaign, dtype=object)])
    row_date = np.concatenate([row_date, np.array(o_date, dtype=object)])

    n = len(row_campaign)
    # Each campaign has a stable CTR/CPC; daily volume varies.
    unique_campaigns, inverse = np.unique(row_campaign, return_inverse=True)
    ctr = rng.uniform(*CTR_RANGE, len(unique_campaigns))[inverse]
    cpc = rng.uniform(*CPC_EUR_RANGE, len(unique_campaigns))[inverse]
    impressions = rng.poisson(MEAN_DAILY_IMPRESSIONS * rng.lognormal(0, 0.3, n))
    clicks = rng.binomial(impressions, ctr)
    spend_micros = np.round(clicks * cpc * rng.uniform(0.9, 1.1, n) * 1_000_000).astype(np.int64)

    order = np.lexsort((row_campaign.astype(str), row_date.astype("datetime64[D]")))
    return pa.table(
        {
            "date": pa.array(row_date[order], type=pa.date32()),
            "campaign_id": row_campaign[order],
            "impressions": impressions[order].astype(np.int64),
            "clicks": clicks[order].astype(np.int64),
            "spend_micros": spend_micros[order],
            "currency": np.full(n, "EUR", dtype=object),
        }
    )


def make_crm_emails(cfg: GeneratorConfig, visitors: VisitorState) -> pa.Table:
    """Weekly-ish emails to subscribed visitors, from their first visit on."""
    rng = rng_for(cfg.seed, "crm")
    c = cfg.crm
    window_end = day_to_us(cfg.start_date) + cfg.days * US_PER_DAY

    subscribed = np.flatnonzero(rng.random(len(visitors.visitor_ids)) < c.subscribed_share)
    first_seen = visitors.first_seen_us[subscribed]
    weeks_left = (window_end - first_seen) / (7 * US_PER_DAY)
    n_emails = rng.poisson(weeks_left * c.emails_per_week)

    visitor_idx = np.repeat(subscribed, n_emails)
    n = len(visitor_idx)
    # Spread each visitor's emails uniformly between first visit and the window end.
    sent = visitors.first_seen_us[visitor_idx] + (
        rng.random(n) * (window_end - visitors.first_seen_us[visitor_idx])
    ).astype(np.int64)
    order = np.argsort(sent, kind="stable")  # email ids follow send time
    sent, visitor_idx = sent[order], visitor_idx[order]

    opened = rng.random(n) < c.open_rate
    clicked = opened & (rng.random(n) < c.click_rate_given_open)
    opened_at = np.minimum(
        sent + rng.exponential(6 * US_PER_HOUR, n).astype(np.int64), window_end - 1
    )
    clicked_at = np.minimum(opened_at + rng.integers(5, 600, n) * 1_000_000, window_end - 1)

    return pa.table(
        {
            "email_id": make_ids("em_", n),
            "visitor_id": visitors.visitor_ids[visitor_idx],
            "sent_at": ts_array(sent),
            "opened_at": ts_array(opened_at, mask=~opened),
            "clicked_at": ts_array(clicked_at, mask=~clicked),
            "campaign_type": np.array(CRM_CAMPAIGN_TYPES, dtype=object)[
                rng.integers(0, len(CRM_CAMPAIGN_TYPES), n)
            ],
        }
    )
