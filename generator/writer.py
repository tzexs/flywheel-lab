"""Write generated tables to the landing zone.

Layout (all under the output root, default `data/`):

    landing/<source>/date=YYYY-MM-DD/part-0.parquet   daily event files
    landing/activities/snapshot.parquet               catalog snapshot
    landing/_arrivals.json                            when each daily file "lands" (P4)
    mock_ads_api/campaigns.parquet                    backing data for the mock Ads API
    mock_ads_api/ad_spend_daily.parquet
"""

from __future__ import annotations

import json
import shutil
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from generator.config import GeneratorConfig

# Daily sources and the timestamp column that decides their partition date.
DAILY_SOURCES = {
    "visitors": "first_seen_at",
    "sessions": "started_at",
    "search_requests": "ts",
    "clicks": "ts",
    "bookings": "ts",
    "crm_emails": "sent_at",
}
# Sources that make up "product events" (the ones that land late in P4).
PRODUCT_EVENT_SOURCES = ["visitors", "sessions", "search_requests", "clicks", "bookings"]


def partition_path(root: Path, source: str, day: date) -> Path:
    return root / "landing" / source / f"date={day.isoformat()}" / "part-0.parquet"


def write_daily(
    table: pa.Table, source: str, ts_column: str, cfg: GeneratorConfig, root: Path
) -> None:
    """One file per day for every day in the window (empty days get an empty file).

    Writing empty files keeps "the file for day D exists" a reliable signal for sensors.
    """
    days = pc.cast(table.column(ts_column), pa.date32()).to_numpy(zero_copy_only=False)
    day_idx = (days - np.datetime64(cfg.start_date, "D")).astype(int)
    order = np.argsort(day_idx, kind="stable")
    bounds = np.searchsorted(day_idx[order], np.arange(cfg.days + 1))
    for i in range(cfg.days):
        rows = order[bounds[i] : bounds[i + 1]]
        path = partition_path(root, source, cfg.start_date + timedelta(days=i))
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table.take(pa.array(rows)), path)


def arrival_manifest(cfg: GeneratorConfig) -> dict:
    """When each daily file becomes available upstream (P4).

    Files for day D normally land at `normal_arrival_hour` on D+1, before the
    daily run at `scheduled_run_hour`. Product events for `late_arrival.date`
    land at `late_arrival_hour`, after the scheduled run.
    """
    la = cfg.late_arrival
    arrivals: dict[str, dict[str, str]] = {}
    for source in DAILY_SOURCES:
        arrivals[source] = {}
        for i in range(cfg.days):
            day = cfg.start_date + timedelta(days=i)
            late = source in PRODUCT_EVENT_SOURCES and day == la.date
            hour = la.late_arrival_hour if late else la.normal_arrival_hour
            next_day = day + timedelta(days=1)
            ts = datetime(next_day.year, next_day.month, next_day.day, hour, tzinfo=UTC)
            arrivals[source][day.isoformat()] = ts.isoformat()
    return {
        "scheduled_run_hour_utc": la.scheduled_run_hour,
        "late_date": la.date.isoformat(),
        "late_sources": PRODUCT_EVENT_SOURCES,
        "arrivals": arrivals,
    }


def write_all(tables: dict[str, pa.Table], cfg: GeneratorConfig, root: Path) -> None:
    """Replace the landing zone and mock Ads API data under `root` with `tables`."""
    for sub in ("landing", "mock_ads_api"):
        shutil.rmtree(root / sub, ignore_errors=True)  # idempotent: full rewrite

    for source, ts_column in DAILY_SOURCES.items():
        write_daily(tables[source], source, ts_column, cfg, root)

    (root / "landing" / "activities").mkdir(parents=True, exist_ok=True)
    pq.write_table(tables["activities"], root / "landing" / "activities" / "snapshot.parquet")

    (root / "mock_ads_api").mkdir(parents=True, exist_ok=True)
    pq.write_table(tables["campaigns"], root / "mock_ads_api" / "campaigns.parquet")
    pq.write_table(tables["ad_spend_daily"], root / "mock_ads_api" / "ad_spend_daily.parquet")

    (root / "landing" / "_arrivals.json").write_text(json.dumps(arrival_manifest(cfg), indent=2))
