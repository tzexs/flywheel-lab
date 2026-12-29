"""Mock Ads API: Google Ads-like and Meta Ads-like JSON over the generated campaigns.

It is deliberately *shaped* like the real APIs, because the interesting work in
an ads connector is dealing with those shapes:

- Google Ads (like a GAQL `search` response): nested objects
  (`campaign.id`, `segments.date`, `metrics.cost_micros`), int64 values encoded
  as strings, money in micros, pagination with `next_page_token`.
- Meta Marketing API (like `/insights`): flat rows, every number is a string,
  spend in currency units ("12.34"), `time_range` as a JSON query parameter,
  cursor pagination in `paging.cursors.after`.

Run it standalone with `make ads-api` (uvicorn on port 8008). The connectors
can also call it in-process, without a server (see ingestion/connectors/http.py).
"""

from __future__ import annotations

import base64
import json
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
from fastapi import FastAPI, HTTPException, Query

from ingestion.paths import mock_ads_dir

GOOGLE_CUSTOMER_ID = "1234567890"
META_ACCOUNT_ID = "act_998877"
API_CURRENCY = "EUR"

GOOGLE_CHANNEL_TYPE = {
    "search": "SEARCH",
    "performance_max": "PERFORMANCE_MAX",
    "display": "DISPLAY",
}
META_OBJECTIVE = {
    "conversions": "OUTCOME_SALES",
    "traffic": "OUTCOME_TRAFFIC",
    "awareness": "OUTCOME_AWARENESS",
}


def _encode_offset(offset: int) -> str:
    return base64.urlsafe_b64encode(f"offset:{offset}".encode()).decode()


def _decode_offset(token: str | None) -> int:
    if not token:
        return 0
    try:
        return int(base64.urlsafe_b64decode(token.encode()).decode().removeprefix("offset:"))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="invalid page token") from exc


def create_app(data_dir: Path | None = None) -> FastAPI:
    """Build the app over the generator's mock_ads_api Parquet files."""
    source = data_dir or mock_ads_dir()
    campaigns = pq.read_table(source / "campaigns.parquet").to_pylist()
    spend = pq.read_table(source / "ad_spend_daily.parquet").to_pylist()
    names = {c["campaign_id"]: c["name"] for c in campaigns}

    app = FastAPI(title="Mock Ads API (synthetic data)")

    def spend_rows(prefix: str, start: date, end: date) -> list[dict]:
        rows = [
            r for r in spend if r["campaign_id"].startswith(prefix) and start <= r["date"] <= end
        ]
        return sorted(rows, key=lambda r: (r["date"], r["campaign_id"]))

    # --- Google Ads ---------------------------------------------------------------------

    @app.get("/google-ads/v18/customers/{customer_id}/campaigns")
    def google_campaigns(customer_id: str) -> dict:
        if customer_id != GOOGLE_CUSTOMER_ID:
            raise HTTPException(status_code=404, detail="customer not found")
        results = [
            {
                "campaign": {
                    "id": c["campaign_id"],
                    "name": c["name"],
                    "status": "ENABLED",
                    "advertising_channel_type": GOOGLE_CHANNEL_TYPE[c["objective"]],
                }
            }
            for c in campaigns
            if c["platform"] == "google_ads"
        ]
        return {"results": results}

    @app.get("/google-ads/v18/customers/{customer_id}/campaign-metrics")
    def google_campaign_metrics(
        customer_id: str,
        start_date: date,
        end_date: date,
        page_size: int = Query(500, ge=1, le=10_000),
        page_token: str | None = None,
    ) -> dict:
        if customer_id != GOOGLE_CUSTOMER_ID:
            raise HTTPException(status_code=404, detail="customer not found")
        rows = spend_rows("gads_", start_date, end_date)
        offset = _decode_offset(page_token)
        page = rows[offset : offset + page_size]
        results = [
            {
                # Deleted campaigns still report spend but have no name (P3).
                "campaign": {"id": r["campaign_id"], "name": names.get(r["campaign_id"])},
                "segments": {"date": r["date"].isoformat()},
                "metrics": {
                    "impressions": str(r["impressions"]),
                    "clicks": str(r["clicks"]),
                    "cost_micros": str(r["spend_micros"]),
                },
                "customer": {"currency_code": r["currency"]},
            }
            for r in page
        ]
        next_offset = offset + page_size
        return {
            "results": results,
            "next_page_token": _encode_offset(next_offset) if next_offset < len(rows) else None,
            "total_results_count": str(len(rows)),
        }

    # --- Meta Ads -----------------------------------------------------------------------

    @app.get("/meta-ads/v21.0/{account_id}/campaigns")
    def meta_campaigns(account_id: str) -> dict:
        if account_id != META_ACCOUNT_ID:
            raise HTTPException(status_code=404, detail="ad account not found")
        data = [
            {
                "id": c["campaign_id"],
                "name": c["name"],
                "objective": META_OBJECTIVE[c["objective"]],
                "status": "ACTIVE",
            }
            for c in campaigns
            if c["platform"] == "meta_ads"
        ]
        return {"data": data}

    @app.get("/meta-ads/v21.0/{account_id}/insights")
    def meta_insights(
        account_id: str,
        time_range: str = Query(
            ..., description='JSON, e.g. {"since":"2026-09-01","until":"2026-09-07"}'
        ),
        level: str = "campaign",
        time_increment: int = 1,
        limit: int = Query(500, ge=1, le=10_000),
        after: str | None = None,
    ) -> dict:
        if account_id != META_ACCOUNT_ID:
            raise HTTPException(status_code=404, detail="ad account not found")
        if level != "campaign" or time_increment != 1:
            raise HTTPException(status_code=400, detail="only level=campaign, time_increment=1")
        try:
            window = json.loads(time_range)
            since, until = date.fromisoformat(window["since"]), date.fromisoformat(window["until"])
        except (ValueError, KeyError, TypeError) as exc:
            raise HTTPException(status_code=400, detail="invalid time_range") from exc

        rows = spend_rows("meta_", since, until)
        offset = _decode_offset(after)
        page = rows[offset : offset + limit]
        data = [
            {
                "campaign_id": r["campaign_id"],
                "campaign_name": names.get(r["campaign_id"]),
                "date_start": r["date"].isoformat(),
                "date_stop": r["date"].isoformat(),
                "impressions": str(r["impressions"]),
                "clicks": str(r["clicks"]),
                "spend": f"{r['spend_micros'] / 1_000_000:.2f}",
                "account_currency": r["currency"],
            }
            for r in page
        ]
        paging: dict = {
            "cursors": {
                "before": _encode_offset(offset),
                "after": _encode_offset(offset + len(page)),
            }
        }
        if offset + limit < len(rows):
            paging["next"] = (
                f"/meta-ads/v21.0/{account_id}/insights?after={paging['cursors']['after']}"
            )
        return {"data": data, "paging": paging}

    return app


def app() -> FastAPI:  # factory for `uvicorn --factory`
    return create_app()
