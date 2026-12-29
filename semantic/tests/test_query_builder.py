"""query_builder: compiled SQL shape (no data needed) and numbers on the warehouse."""

from __future__ import annotations

import pytest

from semantic.query_builder import (
    WAREHOUSE,
    MetricQuery,
    QueryError,
    compile_query,
    load_model,
    run,
)

needs_warehouse = pytest.mark.skipif(not WAREHOUSE.exists(), reason="run make dbt first")


def test_every_metric_has_the_required_fields():
    model = load_model()
    required = {
        "gmv_eur",
        "net_revenue_eur",
        "bookings",
        "conversion_rate",
        "ad_spend_eur",
        "roas",
        "cac_eur",
        "d30_retention",
    }
    assert required <= set(model.metrics)
    for m in model.metrics.values():
        assert m.owner and m.description and m.domain
        assert m.default_grain in ("day", "week", "month")
        if m.type == "simple":
            assert m.model and m.expression and m.time


def test_unknown_metric_dimension_and_grain_are_refused():
    with pytest.raises(QueryError, match="unknown metric"):
        compile_query(MetricQuery("profit"))
    with pytest.raises(QueryError, match="cannot be sliced"):
        compile_query(MetricQuery("roas", dimensions=["destination"]))
    with pytest.raises(QueryError, match="grain"):
        compile_query(MetricQuery("gmv_eur", grain="year"))
    with pytest.raises(QueryError, match="both start and end"):
        compile_query(MetricQuery("gmv_eur", start="2026-10-01"))


def test_filter_values_are_parameters_not_sql():
    evil = "Rome') or 1=1 --"
    compiled = compile_query(
        MetricQuery("gmv_eur", "2026-10-01", "2026-10-31", filters={"destination": evil})
    )
    assert evil not in compiled.sql
    assert evil in compiled.params


def test_default_period_is_last_full_month_before_reference_date():
    compiled = compile_query(MetricQuery("gmv_eur"))
    assert compiled.used_default_period
    assert (compiled.start.isoformat(), compiled.end.isoformat()) == ("2026-10-01", "2026-10-31")


def test_ratio_metric_divides_sums_and_maps_dimensions_per_model():
    sql = compile_query(
        MetricQuery("roas", "2026-11-01", "2026-11-30", dimensions=["platform"])
    ).sql
    assert "attributed_platform as platform" in sql  # numerator model's column
    assert "platform as platform" in sql  # denominator model's column
    assert "num.value / nullif(den.value, 0)" in sql
    assert "full outer join den using (platform)" in sql


@needs_warehouse
def test_ratio_equals_numerator_over_denominator():
    period = ("2026-11-01", "2026-11-30")
    roas = run(MetricQuery("roas", *period)).total
    revenue = run(MetricQuery("attributed_net_revenue_eur", *period)).total
    spend = run(MetricQuery("ad_spend_eur", *period)).total
    assert roas == pytest.approx(revenue / spend)


@needs_warehouse
def test_dimension_slices_add_up_to_the_total():
    period = ("2026-10-01", "2026-10-31")
    total = run(MetricQuery("gmv_eur", *period)).total
    by_category = run(MetricQuery("gmv_eur", *period, dimensions=["category"])).rows
    assert sum(r["value"] for r in by_category) == pytest.approx(total)


@needs_warehouse
def test_list_filter_and_grain():
    rows = run(
        MetricQuery(
            "bookings",
            "2026-10-01",
            "2026-10-31",
            filters={"destination": ["Rome", "Paris"]},
            grain="week",
        )
    ).rows
    assert rows and all(set(r) == {"period", "value"} for r in rows)
