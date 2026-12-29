"""Entry point: build all synthetic tables in memory, then write them to disk.

    uv run python -m generator                     # default config, writes to data/
    uv run python -m generator --output /tmp/x     # somewhere else

Order of the steps follows the dependencies between entities:
catalog -> visitors/sessions -> search requests/clicks -> bookings -> marketing.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import pyarrow as pa

from generator.bookings import make_bookings
from generator.catalog import make_activities, make_campaigns
from generator.config import DEFAULT_CONFIG_PATH, GeneratorConfig, load_config
from generator.marketing import make_ad_spend_daily, make_crm_emails
from generator.search import make_search_and_clicks
from generator.visitors import make_visitors_and_sessions
from generator.writer import write_all

REPO_ROOT = Path(__file__).resolve().parents[1]


def generate(cfg: GeneratorConfig) -> dict[str, pa.Table]:
    """Build every table in memory. Pure function of the config (fixed seed)."""
    activities = make_activities(cfg)
    campaigns = make_campaigns(cfg)
    visitors, sessions, visitor_state = make_visitors_and_sessions(cfg, campaigns)
    search_requests, clicks, click_state = make_search_and_clicks(cfg, visitor_state, activities)
    bookings = make_bookings(cfg, visitor_state, activities, search_requests, click_state)
    return {
        "activities": activities,
        "campaigns": campaigns,
        "visitors": visitors,
        "sessions": sessions,
        "search_requests": search_requests,
        "clicks": clicks,
        "bookings": bookings,
        "ad_spend_daily": make_ad_spend_daily(cfg, campaigns),
        "crm_emails": make_crm_emails(cfg, visitor_state),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
    parser.add_argument("--output", type=Path, default=REPO_ROOT / "data")
    args = parser.parse_args()

    started = time.perf_counter()
    cfg = load_config(args.config)
    print(f"Generating {cfg.days} days from {cfg.start_date} (seed={cfg.seed}) ...")
    tables = generate(cfg)
    write_all(tables, cfg, args.output)
    for name, table in tables.items():
        print(f"  {name:<16} {table.num_rows:>10,} rows")
    print(f"Wrote landing zone to {args.output} in {time.perf_counter() - started:.1f}s")


if __name__ == "__main__":
    main()
