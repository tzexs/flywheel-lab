"""Activities (the product catalog) and ad campaigns."""

from __future__ import annotations

import numpy as np
import pyarrow as pa

from generator.common import make_ids, rng_for
from generator.config import GeneratorConfig

CATEGORIES = ["tours", "museums", "food", "day_trips", "outdoor", "attractions"]
# Median price per category in EUR; prices are log-normal around these.
CATEGORY_MEDIAN_PRICE_EUR = {
    "tours": 45.0,
    "museums": 25.0,
    "food": 70.0,
    "day_trips": 95.0,
    "outdoor": 60.0,
    "attractions": 35.0,
}
MIN_ACTIVITIES_PER_DESTINATION = 30

GOOGLE_OBJECTIVES = ["search", "performance_max", "display"]
META_OBJECTIVES = ["conversions", "traffic", "awareness"]


def make_activities(cfg: GeneratorConfig) -> pa.Table:
    """Activities spread over destinations.

    The catalog is less skewed than demand: activities follow sqrt(destination weight),
    so Rome has many activities but an even larger share of *searches* (P2).
    """
    rng = rng_for(cfg.seed, "activities")
    names = list(cfg.destinations)
    sqrt_w = np.sqrt(np.array([cfg.destinations[d] for d in names]))
    spare = cfg.volumes.activities - MIN_ACTIVITIES_PER_DESTINATION * len(names)
    if spare < 0:
        raise ValueError("volumes.activities is too small for the number of destinations")
    counts = MIN_ACTIVITIES_PER_DESTINATION + np.floor(spare * sqrt_w / sqrt_w.sum()).astype(int)
    counts[0] += cfg.volumes.activities - counts.sum()  # rounding remainder

    destination = np.repeat(np.array(names, dtype=object), counts)
    n = len(destination)
    category = np.array(CATEGORIES, dtype=object)[rng.integers(0, len(CATEGORIES), n)]
    median = np.array([CATEGORY_MEDIAN_PRICE_EUR[c] for c in category])
    price = np.round(median * rng.lognormal(0.0, 0.45, n), 2)

    return pa.table(
        {
            "activity_id": make_ids("act_", n, width=5),
            "destination": destination,
            "category": category,
            "price_eur": price,
        }
    )


def make_campaigns(cfg: GeneratorConfig) -> pa.Table:
    """Google Ads campaigns get ids gads_1xxx, Meta Ads campaigns meta_2xxx."""
    rng = rng_for(cfg.seed, "campaigns")
    k = cfg.volumes.campaigns_per_platform
    destinations = list(cfg.destinations)
    rows: dict[str, list[str]] = {"campaign_id": [], "platform": [], "name": [], "objective": []}
    for platform, prefix, base, objectives in [
        ("google_ads", "gads", 1000, GOOGLE_OBJECTIVES),
        ("meta_ads", "meta", 2000, META_OBJECTIVES),
    ]:
        for i in range(k):
            objective = objectives[rng.integers(0, len(objectives))]
            dest = destinations[i % len(destinations)].lower().replace(" ", "_")
            rows["campaign_id"].append(f"{prefix}_{base + i + 1}")
            rows["platform"].append(platform)
            rows["name"].append(f"{prefix}_{objective}_{dest}_{i + 1:02d}")
            rows["objective"].append(objective)
    return pa.table(rows)


def orphan_campaign_ids() -> list[str]:
    """Campaign ids that appear in ad spend but not in `campaigns` (P3).

    Think "campaign deleted in the ads UI, spend still reported".
    """
    return ["gads_1999", "meta_2999"]
