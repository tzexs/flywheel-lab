"""MetricQuery -> SQL over a Unity Catalog metric view -> QueryResult (FLYWHEEL_ENGINE=databricks).

The contract is the one of semantic/query_builder.py, so the agents, tools, tiers and the
benchmark do not change. What changes is where the definition lives:

    DuckDB      metrics.yml expression compiled into SQL by query_builder
    Databricks  the metric view's measure, called with MEASURE(<metric>)

Example (roas by platform, November 2026):

    SELECT platform, MEASURE(roas) AS value,
           MEASURE(attributed_net_revenue_eur) AS numerator, MEASURE(ad_spend_eur) AS denominator
    FROM flywheel.semantic.mv_acquisition
    WHERE period_date BETWEEN :start AND :end
    GROUP BY ALL
    ORDER BY platform

Same safety rules: metric, dimensions and grain are checked against metrics.yml (query_builder
validation is reused), and filter values are bound parameters (:f0, :f1, ...).
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache
from pathlib import Path

import yaml

from dbx import config
from semantic.query_builder import (
    CompiledQuery,
    MetricQuery,
    QueryError,
    QueryResult,
    SemanticModel,
    load_model,
    validate,
)

VIEWS_DIR = Path(__file__).with_name("metric_views")
GRAIN_FIELD = {"day": "period_date", "week": "period_week", "month": "period_month"}


@dataclass(frozen=True)
class MetricView:
    name: str  # mv_bookings
    fields: tuple[str, ...]
    measures: tuple[str, ...]
    text: str  # the YAML, with ${catalog} still in it

    @property
    def full_name(self) -> str:
        return config.table("semantic", self.name)


@cache
def load_views(directory: Path = VIEWS_DIR) -> dict[str, MetricView]:
    views = {}
    for path in sorted(directory.glob("mv_*.yml")):
        text = path.read_text()
        spec = yaml.safe_load(text)
        views[path.stem] = MetricView(
            name=path.stem,
            fields=tuple(f["name"] for f in spec.get("fields", [])),
            measures=tuple(m["name"] for m in spec.get("measures", [])),
            text=text,
        )
    return views


def home_view(metric: str, model: SemanticModel | None = None) -> MetricView:
    """The one view that has the metric as a measure AND every dimension it allows.

    ad_spend_eur is a measure of mv_ad_spend and of mv_acquisition, but only mv_ad_spend has
    objective and campaign_name, so it is the home. tests/test_databricks_backend.py checks
    that every certified metric has exactly one home.
    """
    m = (model or load_model()).metric(metric)
    candidates = [
        v
        for v in load_views().values()
        if metric in v.measures and set(m.dimensions) <= set(v.fields)
    ]
    if len(candidates) != 1:
        raise QueryError(
            f"{metric}: expected one metric view with it and dimensions {sorted(m.dimensions)}, "
            f"found {[v.name for v in candidates]}"
        )
    return candidates[0]


def compile_query(q: MetricQuery, model: SemanticModel | None = None) -> CompiledQuery:
    model = model or load_model()
    m, start, end, used_default = validate(q, model)
    view = home_view(q.metric, model)

    keys, select = [], []
    if q.grain != "total":
        select.append(f"{GRAIN_FIELD[q.grain]} AS period")
        keys.append("period")
    for dim in q.dimensions:
        select.append(f"{dim}")
        keys.append(dim)
    select.append(f"MEASURE({q.metric}) AS value")
    if m.type == "ratio":
        select.append(f"MEASURE({m.numerator}) AS numerator")
        select.append(f"MEASURE({m.denominator}) AS denominator")

    params: dict = {"start": start, "end": end}
    where = ["period_date BETWEEN :start AND :end"]
    for dim, value in sorted(q.filters.items()):
        values = value if isinstance(value, list) else [value]
        markers = []
        for v in values:
            name = f"f{len(params) - 2}"
            params[name] = str(v)
            markers.append(f":{name}")
        where.append(f"CAST({dim} AS STRING) IN ({', '.join(markers)})")

    sql = f"SELECT {', '.join(select)}\nFROM {view.full_name}\nWHERE {' AND '.join(where)}"
    if keys:
        sql += f"\nGROUP BY ALL\nORDER BY {', '.join(keys)}"
    return CompiledQuery(
        sql=sql, params=params, start=start, end=end, used_default_period=used_default
    )


def run(q: MetricQuery) -> QueryResult:
    from dbx import client

    compiled = compile_query(q)
    result = client.sql(compiled.sql, compiled.params)
    return QueryResult(query=q, compiled=compiled, columns=result.columns, rows=result.rows)
