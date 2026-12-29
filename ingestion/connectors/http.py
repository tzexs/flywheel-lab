"""HTTP access to the mock Ads API.

If MOCK_ADS_API_URL is set (e.g. http://localhost:8008), connectors call a real
server over the network. Otherwise they call the FastAPI app in-process through
its test client: same routes, same JSON, no server to start. That keeps
`make ingest` a single command while the connector code stays a real HTTP client.
"""

from __future__ import annotations

import os
import time

import httpx

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def make_client() -> httpx.Client:
    base_url = os.environ.get("MOCK_ADS_API_URL")
    if base_url:
        return httpx.Client(base_url=base_url, timeout=30.0)
    from fastapi.testclient import TestClient

    from ingestion.mock_ads_api.app import create_app

    return TestClient(create_app())


def get_json(client: httpx.Client, path: str, params: dict | None = None, retries: int = 3) -> dict:
    """GET with a small exponential backoff on throttling / server errors."""
    for attempt in range(retries + 1):
        try:
            response = client.get(path, params=params)
        except httpx.TransportError:
            if attempt == retries:
                raise
        else:
            if response.status_code not in RETRYABLE_STATUS or attempt == retries:
                response.raise_for_status()
                return response.json()
        time.sleep(0.5 * 2**attempt)
    raise AssertionError("unreachable")
