"""The Unity Catalog metric views agree with metrics.yml, checked without a workspace.

1. Structure: every certified metric has exactly one home view with all its dimensions.
2. SQL shape: the Databricks compiler uses MEASURE(), named parameters, no pasted values.
3. Numbers: an emulator evaluates each view's own field and measure expressions on the local
   DuckDB warehouse (they are plain SQL that both engines accept) and must match
   query_builder for every benchmark query. The real check on Databricks is
   `make dbx-parity`; this one catches a wrong definition before deploying.
"""

from __future__ import annotations

import math

import duckdb
import pytest
import yaml

from semantic.databricks.backend import GRAIN_FIELD, compile_query, home_view, load_views
from semantic.evaluate import expected_query, load_items
from semantic.query_builder import WAREHOUSE, MetricQuery, load_model, run, validate

needs_warehouse = pytest.mark.skipif(not WAREHOUSE.exists(), reason="run make dbt first")


def test_every_metric_has_exactly_one_home_view():
    model = load_model()
    for name, metric in model.metrics.items():
        view = home_view(name)
        assert set(metric.dimensions) <= set(view.fields), name
        if metric.type == "ratio":
            assert {metric.numerator, metric.denominator} <= set(view.measures), name


def test_views_follow_the_project_conventions():
    for view in load_views().values():
        spec = yaml.safe_load(view.text)
        assert str(spec["version"]) == "1.1", view.name
        assert "${catalog}" in str(spec["source"]), view.name  # no hard-coded catalog
        assert {"period_date", "period_week", "period_month"} <= set(view.fields), view.name
        assert all(m.get("comment") for m in spec["measures"]), view.name  # docs for Genie/BI


def test_databricks_sql_uses_measure_and_bound_parameters():
    q = MetricQuery(
        "roas",
        "2026-11-01",
        "2026-11-30",
        dimensions=["platform"],
        filters={"platform": ["meta_ads", "google_ads"]},
        grain="week",
    )
    c = compile_query(q)
    assert "FROM flywheel.semantic.mv_acquisition" in c.sql
    assert "MEASURE(roas) AS value" in c.sql and "MEASURE(ad_spend_eur) AS denominator" in c.sql
    assert "period_week AS period" in c.sql and "GROUP BY ALL" in c.sql
    assert "meta_ads" not in c.sql and ":f0" in c.sql and ":f1" in c.sql
    assert c.params["f0"] == "meta_ads" and c.params["f1"] == "google_ads"  # values as given
    assert str(c.params["start"]) == "2026-11-01"


# --- the emulator ----------------------------------------------------------------------------
def emulate(q: MetricQuery) -> list[dict]:
    """Evaluate the home view's YAML expressions for q on DuckDB (same semantics as MEASURE)."""
    model = load_model()
    m, start, end, _ = validate(q, model)
    spec = yaml.safe_load(home_view(q.metric).text)
    fields = {f["name"]: f["expr"] for f in spec["fields"]}
    measures = {x["name"]: x["expr"] for x in spec["measures"]}
    source = str(spec["source"]).replace("${catalog}.", "")
    source = source if " " in source.strip() else f"select * from {source}"

    keys, select = [], []
    if q.grain != "total":
        select.append(f"{fields[GRAIN_FIELD[q.grain]]} as period")
        keys.append("period")
    for dim in q.dimensions:
        select.append(f"{fields[dim]} as {dim}")
        keys.append(dim)
    select.append(f"{measures[q.metric]} as value")
    where, params = [f"{fields['period_date']} between ? and ?"], [start, end]
    for dim, value in sorted(q.filters.items()):
        values = value if isinstance(value, list) else [value]
        where.append(f"cast({fields[dim]} as varchar) in ({', '.join('?' * len(values))})")
        params += [str(v) for v in values]
    sql = f"select {', '.join(select)} from ({source}) src where {' and '.join(where)}"
    if keys:
        sql += f" group by {', '.join(keys)}"
    with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        cur = con.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def _key(row: dict) -> tuple:
    return tuple(
        str(v) for k, v in sorted(row.items()) if k not in ("value", "numerator", "denominator")
    )


@needs_warehouse
def test_metric_view_definitions_match_query_builder_on_every_benchmark_query():
    checked = 0
    for item in load_items():
        for spec in item.get("expect", []):
            q = expected_query(spec)
            truth = {_key(r): r["value"] for r in run(q).rows}
            got = {_key(r): r["value"] for r in emulate(q)}
            assert set(got) == set(truth), (item["id"], q.metric)
            for k, v in truth.items():
                if v is None:
                    assert got[k] is None, (item["id"], k)
                else:
                    assert math.isclose(got[k], v, rel_tol=1e-9), (item["id"], q.metric, k)
            checked += 1
    assert checked >= 30
