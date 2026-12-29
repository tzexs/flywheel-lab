"""Send alerts: one JSON line in logs/alerts.jsonl, and a Slack message if configured.

No Airflow import: the callbacks in callbacks.py turn Airflow context into calls here.
Slack is optional (SLACK_WEBHOOK_URL in .env); the file is always written, so the demo
and tests never depend on the network. A Slack error is logged, never raised: an
alert failing must not fail the task that sent it.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

from flywheel.config import ALERTS_FILE

log = logging.getLogger(__name__)

ICONS = {
    "task_failed": ":red_circle:",
    "dbt_test_error": ":red_circle:",
    "dbt_test_warn": ":large_yellow_circle:",
    "slo_miss": ":alarm_clock:",
}


def send_alert(
    kind: str,
    dag_id: str,
    run_id: str,
    message: str,
    details: dict | None = None,
    alerts_file: Path = ALERTS_FILE,
) -> dict:
    """kind: task_failed | dbt_test_error | dbt_test_warn | slo_miss."""
    alert = {
        "at": datetime.now(UTC).isoformat(timespec="seconds"),
        "kind": kind,
        "dag_id": dag_id,
        "run_id": run_id,
        "message": message,
        "details": details or {},
    }
    alerts_file.parent.mkdir(parents=True, exist_ok=True)
    with alerts_file.open("a") as fh:
        fh.write(json.dumps(alert, default=str) + "\n")
    log.warning("ALERT %s %s: %s", kind, dag_id, message)

    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if webhook:
        _post_to_slack(webhook, f"{ICONS.get(kind, '')} *{dag_id}* ({run_id})\n{message}")
    return alert


def _post_to_slack(webhook: str, text: str) -> None:
    request = urllib.request.Request(
        webhook,
        data=json.dumps({"text": text}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        urllib.request.urlopen(request, timeout=10).close()
    except OSError as exc:  # URLError is an OSError
        log.error("Slack alert not sent: %s", exc)
