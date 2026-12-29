"""The common connector interface and the incremental-load logic shared by all sources.

A connector only knows how to *extract* rows for a date range. Everything else
(choosing the window from state, adding metadata, writing to Delta, saving
state) lives here, once, so every source behaves the same way.
"""

from __future__ import annotations

import json
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Literal

import pyarrow as pa

from ingestion.bronze import add_metadata, replace_date_range, replace_snapshot
from ingestion.paths import state_dir


def load_state(name: str) -> dict:
    path = state_dir() / f"{name}.json"
    return json.loads(path.read_text()) if path.exists() else {}


def save_state(name: str, state: dict) -> None:
    path = state_dir() / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, indent=2) + "\n")


@dataclass
class LoadResult:
    connector: str
    start: date | None
    end: date | None
    rows: int
    skipped: bool = False

    def __str__(self) -> str:
        if self.skipped:
            return f"{self.connector:<30} up to date, nothing to load"
        window = f"{self.start} .. {self.end}" if self.start else "snapshot"
        return f"{self.connector:<30} {self.rows:>9,} rows  {window}"


class Connector(ABC):
    """One source -> one bronze table (`name`) -> one state file (`data/state/<name>.json`)."""

    name: str
    source_label: str  # written to `_source`
    mode: Literal["incremental", "snapshot"] = "incremental"
    date_column: str = "date"  # incremental key and Delta partition column

    @abstractmethod
    def extract(self, start_date: date, end_date: date, state: dict) -> pa.Table:
        """Return the validated records for [start_date, end_date] as an Arrow table."""

    def run(
        self, start: date, end: date, use_state: bool = True, batch_id: str | None = None
    ) -> LoadResult:
        """Extract and load one window.

        use_state=True (CLI default): resume after the last loaded date.
        use_state=False (explicit dates, e.g. an Airflow data interval or a
        backfill): load exactly [start, end], replacing what is there.
        """
        batch_id = batch_id or uuid.uuid4().hex
        state = load_state(self.name)

        if self.mode == "snapshot":
            data = self.extract(start, end, state)
            replace_snapshot(self.name, add_metadata(data, self.source_label, batch_id))
            save_state(self.name, {"last_snapshot_batch_id": batch_id, "updated_at": _now()})
            return LoadResult(self.name, None, None, data.num_rows)

        last = (
            date.fromisoformat(state["last_loaded_date"]) if "last_loaded_date" in state else None
        )
        if use_state and last is not None:
            start = max(start, last + timedelta(days=1))
        if start > end:
            return LoadResult(self.name, start, end, 0, skipped=True)

        data = self.extract(start, end, state)
        replace_date_range(
            self.name, add_metadata(data, self.source_label, batch_id), self.date_column, start, end
        )
        new_last = max(end, last) if last else end
        save_state(
            self.name,
            {
                "last_loaded_date": new_last.isoformat(),
                "last_batch_id": batch_id,
                "updated_at": _now(),
            },
        )
        return LoadResult(self.name, start, end, data.num_rows)


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def daterange(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]
