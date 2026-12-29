"""Google Ads and Meta Ads connectors for the mock Ads API.

Each API row is validated with a pydantic model (wrong types or missing fields
fail the batch loudly) and flattened into a typed bronze row. Bronze keeps the
API's own field names (`metrics_cost_micros`, `spend`, ...): renaming and unit
conversion are dbt staging's job, so bronze stays a faithful copy of the source.
"""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field

from ingestion.connectors.base import Connector
from ingestion.connectors.http import get_json, make_client
from ingestion.mock_ads_api.app import GOOGLE_CUSTOMER_ID, META_ACCOUNT_ID

PAGE_SIZE = 500
CURRENCY = Field(pattern=r"^[A-Z]{3}$")


class _ApiModel(BaseModel):
    # Ignore new fields the API may add; fail on missing or badly typed ones.
    model_config = ConfigDict(extra="ignore", frozen=True)


# --- Google Ads ------------------------------------------------------------------------


class GoogleCampaign(_ApiModel):
    id: str
    name: str | None = None
    status: str | None = None
    advertising_channel_type: str | None = None


class GoogleSegments(_ApiModel):
    date: date


class GoogleMetrics(_ApiModel):
    impressions: int = Field(ge=0)  # the API sends int64 as strings; pydantic parses them
    clicks: int = Field(ge=0)
    cost_micros: int = Field(ge=0)


class GoogleCustomer(_ApiModel):
    currency_code: str = CURRENCY


class GoogleCampaignMetricsRow(_ApiModel):
    campaign: GoogleCampaign
    segments: GoogleSegments
    metrics: GoogleMetrics
    customer: GoogleCustomer

    def to_bronze(self) -> dict:
        return {
            "campaign_id": self.campaign.id,
            "campaign_name": self.campaign.name,
            "segments_date": self.segments.date,
            "metrics_impressions": self.metrics.impressions,
            "metrics_clicks": self.metrics.clicks,
            "metrics_cost_micros": self.metrics.cost_micros,
            "customer_currency_code": self.customer.currency_code,
        }


GOOGLE_METRICS_SCHEMA = pa.schema(
    [
        ("campaign_id", pa.string()),
        ("campaign_name", pa.string()),
        ("segments_date", pa.date32()),
        ("metrics_impressions", pa.int64()),
        ("metrics_clicks", pa.int64()),
        ("metrics_cost_micros", pa.int64()),
        ("customer_currency_code", pa.string()),
    ]
)


class GoogleAdsCampaignMetrics(Connector):
    name = "google_ads_campaign_metrics"
    source_label = f"mock_ads_api:/google-ads/v18/customers/{GOOGLE_CUSTOMER_ID}/campaign-metrics"
    date_column = "segments_date"

    def extract(self, start_date: date, end_date: date, state: dict) -> pa.Table:
        path = f"/google-ads/v18/customers/{GOOGLE_CUSTOMER_ID}/campaign-metrics"
        params: dict = {
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "page_size": PAGE_SIZE,
        }
        rows: list[dict] = []
        with make_client() as client:
            while True:
                body = get_json(client, path, params)
                rows += [
                    GoogleCampaignMetricsRow.model_validate(r).to_bronze() for r in body["results"]
                ]
                if not body.get("next_page_token"):
                    break
                params["page_token"] = body["next_page_token"]
        return pa.Table.from_pylist(rows, schema=GOOGLE_METRICS_SCHEMA)


class GoogleAdsCampaigns(Connector):
    name = "google_ads_campaigns"
    source_label = f"mock_ads_api:/google-ads/v18/customers/{GOOGLE_CUSTOMER_ID}/campaigns"
    mode = "snapshot"

    def extract(self, start_date: date, end_date: date, state: dict) -> pa.Table:
        with make_client() as client:
            body = get_json(client, f"/google-ads/v18/customers/{GOOGLE_CUSTOMER_ID}/campaigns")
        campaigns = [GoogleCampaign.model_validate(r["campaign"]) for r in body["results"]]
        return pa.Table.from_pylist(
            [
                {
                    "campaign_id": c.id,
                    "campaign_name": c.name,
                    "campaign_status": c.status,
                    "advertising_channel_type": c.advertising_channel_type,
                }
                for c in campaigns
            ],
            schema=pa.schema(
                [
                    ("campaign_id", pa.string()),
                    ("campaign_name", pa.string()),
                    ("campaign_status", pa.string()),
                    ("advertising_channel_type", pa.string()),
                ]
            ),
        )


# --- Meta Ads --------------------------------------------------------------------------


class MetaInsightsRow(_ApiModel):
    campaign_id: str
    campaign_name: str | None = None
    date_start: date
    date_stop: date
    impressions: int = Field(ge=0)
    clicks: int = Field(ge=0)
    spend: Decimal = Field(ge=0, decimal_places=2)  # currency units as a string, e.g. "12.34"
    account_currency: str = CURRENCY


META_INSIGHTS_SCHEMA = pa.schema(
    [
        ("campaign_id", pa.string()),
        ("campaign_name", pa.string()),
        ("date_start", pa.date32()),
        ("date_stop", pa.date32()),
        ("impressions", pa.int64()),
        ("clicks", pa.int64()),
        ("spend", pa.decimal128(18, 2)),
        ("account_currency", pa.string()),
    ]
)


class MetaCampaign(_ApiModel):
    id: str
    name: str
    objective: str | None = None
    status: str | None = None


class MetaAdsInsights(Connector):
    name = "meta_ads_insights"
    source_label = f"mock_ads_api:/meta-ads/v21.0/{META_ACCOUNT_ID}/insights"
    date_column = "date_start"

    def extract(self, start_date: date, end_date: date, state: dict) -> pa.Table:
        path = f"/meta-ads/v21.0/{META_ACCOUNT_ID}/insights"
        params: dict = {
            "time_range": json.dumps(
                {"since": start_date.isoformat(), "until": end_date.isoformat()}
            ),
            "level": "campaign",
            "time_increment": 1,
            "limit": PAGE_SIZE,
        }
        rows: list[dict] = []
        with make_client() as client:
            while True:
                body = get_json(client, path, params)
                rows += [MetaInsightsRow.model_validate(r).model_dump() for r in body["data"]]
                if "next" not in body["paging"]:
                    break
                params["after"] = body["paging"]["cursors"]["after"]
        return pa.Table.from_pylist(rows, schema=META_INSIGHTS_SCHEMA)


class MetaAdsCampaigns(Connector):
    name = "meta_ads_campaigns"
    source_label = f"mock_ads_api:/meta-ads/v21.0/{META_ACCOUNT_ID}/campaigns"
    mode = "snapshot"

    def extract(self, start_date: date, end_date: date, state: dict) -> pa.Table:
        with make_client() as client:
            body = get_json(client, f"/meta-ads/v21.0/{META_ACCOUNT_ID}/campaigns")
        campaigns = [MetaCampaign.model_validate(r) for r in body["data"]]
        return pa.Table.from_pylist(
            [c.model_dump() for c in campaigns],
            schema=pa.schema(
                [
                    ("id", pa.string()),
                    ("name", pa.string()),
                    ("objective", pa.string()),
                    ("status", pa.string()),
                ]
            ),
        )
