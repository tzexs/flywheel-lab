# 0005 — Mock Ads API: FastAPI, called in-process by default

**Status:** accepted (phase 2)

## Context
The spec allows a FastAPI app or a plain Python module for the mock Google Ads /
Meta Ads API. The connector is where real ingestion work lives: pagination,
odd field shapes, strings-for-numbers, retries. A plain function call would skip
all of that.

## Decision
- **FastAPI app** (`ingestion/mock_ads_api/app.py`) whose responses are *shaped*
  like the real APIs: Google's nested `campaign.id` / `segments.date` /
  `metrics.cost_micros` with int64-as-string and `next_page_token`; Meta's flat
  rows with `spend` as a decimal string, `time_range` as a JSON query parameter
  and cursor paging. Deleted campaigns (P3) still report spend, with a null name.
- Connectors are **real HTTP clients** (`httpx`). By default they talk to the app
  **in-process** through FastAPI's `TestClient` (same routes, same JSON, no
  server to start), so `make ingest` stays one command. Setting
  `MOCK_ADS_API_URL=http://localhost:8008` (with `make ads-api` running) sends
  the same calls over the network.
- `get_json` retries 429/5xx and transport errors with exponential backoff.

## Alternatives considered
- *Plain Python module*: simplest, but no HTTP, pagination or serialization to
  handle, so the connector would demonstrate nothing.
- *Always run a server* (or a Docker service): more moving parts for every
  run and every test, for no extra realism in the connector code.

## Consequences
- The mock does not do auth, rate limits or GAQL parsing; those are listed as
  limitations. The retry path is implemented but not exercised by the mock.
