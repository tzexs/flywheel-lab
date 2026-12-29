"""The Databricks bronze writer issues the right SQL, checked with a fake client (no workspace)."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pyarrow as pa
import pytest

from dbx import client
from ingestion import databricks_bronze


@pytest.fixture
def fake(monkeypatch):
    calls = SimpleNamespace(sql=[], uploads=[], existing=set())
    monkeypatch.setattr(
        client,
        "sql",
        lambda statement, params=None, schema=None: calls.sql.append(" ".join(statement.split())),
    )
    monkeypatch.setattr(client, "upload", lambda local, target: calls.uploads.append(target))
    tables = SimpleNamespace(
        exists=lambda name: SimpleNamespace(table_exists=name in calls.existing)
    )
    monkeypatch.setattr(client, "workspace", lambda: SimpleNamespace(tables=tables))
    return calls


DAY = date(2026, 11, 20)
DATA = pa.table({"booking_id": ["b1"], "event_date": pa.array([DAY], pa.date32())})


def test_first_load_creates_a_clustered_table_from_the_uploaded_file(fake):
    databricks_bronze.replace_date_range("product_bookings", DATA, "event_date", DAY, DAY)
    assert fake.uploads[0].startswith("/Volumes/flywheel/raw/landing/_uploads/product_bookings/")
    assert fake.sql[0].startswith(
        "CREATE TABLE flywheel.bronze.product_bookings CLUSTER BY (`event_date`) AS SELECT "
        "`booking_id`, `event_date` FROM read_files('/Volumes/flywheel/raw/landing/_uploads/"
    )


def test_reload_replaces_exactly_the_window(fake):
    fake.existing.add("flywheel.bronze.product_bookings")
    databricks_bronze.replace_date_range("product_bookings", DATA, "event_date", DAY, DAY)
    assert fake.sql[0].startswith(
        "INSERT INTO flywheel.bronze.product_bookings REPLACE WHERE "
        "`event_date` BETWEEN DATE'2026-11-20' AND DATE'2026-11-20' SELECT"
    )


def test_an_empty_window_deletes_instead_of_uploading(fake):
    fake.existing.add("flywheel.bronze.product_bookings")
    databricks_bronze.replace_date_range(
        "product_bookings", DATA.slice(0, 0), "event_date", DAY, DAY
    )
    assert fake.uploads == []
    assert fake.sql == [
        "DELETE FROM flywheel.bronze.product_bookings WHERE "
        "`event_date` BETWEEN DATE'2026-11-20' AND DATE'2026-11-20'"
    ]


def test_snapshot_is_a_create_or_replace(fake):
    databricks_bronze.replace_snapshot("google_ads_campaigns", DATA)
    assert fake.sql[0].startswith("CREATE OR REPLACE TABLE flywheel.bronze.google_ads_campaigns AS")


def test_statement_values_are_cast_from_the_result_schema():
    assert client._cast("42", "LONG") == 42 and client._cast("1.5", "DECIMAL") == 1.5
    assert client._cast("true", "BOOLEAN") is True and client._cast(None, "DOUBLE") is None
    assert client._cast("2026-11-01", "DATE") == "2026-11-01"
    p = client._param("start", date(2026, 11, 1))
    assert (p.name, p.value, p.type) == ("start", "2026-11-01", "DATE")
    assert client._param("f0", "meta_ads").type == "STRING"
