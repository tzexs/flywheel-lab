"""Every ingestion source, grouped the way the Airflow ingestion DAGs will be (phase 3).

Group     -> bronze tables
ads       -> google_ads_campaign_metrics, google_ads_campaigns, meta_ads_insights,
             meta_ads_campaigns
product   -> product_visitors, product_sessions, product_search_requests, product_clicks,
             product_bookings, product_activities
crm       -> crm_emails
"""

from __future__ import annotations

from ingestion.connectors.ads import (
    GoogleAdsCampaignMetrics,
    GoogleAdsCampaigns,
    MetaAdsCampaigns,
    MetaAdsInsights,
)
from ingestion.connectors.base import Connector
from ingestion.connectors.landing import LandingDailyFiles, LandingSnapshot


def all_groups() -> dict[str, list[Connector]]:
    return {
        "ads": [
            GoogleAdsCampaigns(),
            MetaAdsCampaigns(),
            GoogleAdsCampaignMetrics(),
            MetaAdsInsights(),
        ],
        "product": [
            LandingSnapshot("activities", "product_activities"),
            LandingDailyFiles("visitors", "product_visitors"),
            LandingDailyFiles("sessions", "product_sessions"),
            LandingDailyFiles("search_requests", "product_search_requests"),
            LandingDailyFiles("clicks", "product_clicks"),
            LandingDailyFiles("bookings", "product_bookings"),
        ],
        "crm": [LandingDailyFiles("crm_emails", "crm_emails")],
    }


def select(name: str) -> list[Connector]:
    """`all`, a group name, or one connector name."""
    groups = all_groups()
    if name == "all":
        return [c for connectors in groups.values() for c in connectors]
    if name in groups:
        return groups[name]
    for connectors in groups.values():
        for c in connectors:
            if c.name == name:
                return [c]
    known = sorted(list(groups) + [c.name for cs in groups.values() for c in cs])
    raise SystemExit(f"Unknown source {name!r}. Choose 'all' or one of: {', '.join(known)}")
