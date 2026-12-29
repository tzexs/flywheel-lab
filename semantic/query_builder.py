"""Deterministic compiler: (metric, dimensions, filters, period, grain) -> SQL -> numbers.

This is the only way the agents obtain numbers (ADR 0018). It is plain Python, tested
without any LLM (semantic/tests/test_query_builder.py):
- metrics and dimensions must exist in semantic/metrics.yml (no free-form SQL);
- filter values are bound as query parameters, never pasted into SQL;
- ratio metrics are computed as two aggregates joined on the same keys, then divided,
  so ROAS is sum(revenue)/sum(spend), never an average of daily ratios.

    from semantic.query_builder import MetricQuery, run
    run(MetricQuery("roas", start="2026-11-01", end="2026-11-30", dimensions=["platform"]))
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date, timedelta
from functools import cache
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
METRICS_PATH = Path(__file__).with_name("metrics.yml")
DATA_DIR = Path(os.environ.get("FLYWHEEL_DATA_DIR", REPO_ROOT / "data"))
WAREHOUSE = Path(os.environ.get("FLYWHEEL_WAREHOUSE", DATA_DIR / "warehouse.duckdb"))
GRAINS = ("total", "day", "week", "month")


class QueryError(ValueError):
    """A query the semantic layer refuses: unknown metric, dimension, grain or period."""


@dataclass(frozen=True)
class Metric:
    name: str
    domain: str
    owner: str
    description: str
    unit: str
    dimensions: dict[str, str]  # dimension name -> column in `model`
    default_grain: str
    type: str = "simple"
    model: str | None = None
    expression: str | None = None
    time: str | None = None
    filters: tuple[str, ...] = ()
    numerator: str | None = None
    denominator: str | None = None

    def public(self) -> dict:
        """What describe_metric shows an agent (no SQL internals needed to use it)."""
        info = {
            "name": self.name,
            "domain": self.domain,
            "owner": self.owner,
            "description": self.description,
            "unit": self.unit,
            "dimensions": sorted(self.dimensions),
            "default_grain": self.default_grain,
        }
        if self.type == "ratio":
            info["definition"] = f"{self.numerator} / {self.denominator}"
        return info


@dataclass(frozen=True)
class SemanticModel:
    reference_date: date
    default_period: str
    metrics: dict[str, Metric]

    def metric(self, name: str) -> Metric:
        if name not in self.metrics:
            raise QueryError(f"unknown metric {name!r}; certified metrics: {sorted(self.metrics)}")
        return self.metrics[name]

    def for_domain(self, domain: str) -> list[Metric]:
        return [m for m in self.metrics.values() if m.domain == domain]

    def default_window(self) -> tuple[date, date]:
        """last_full_month: the calendar month before the reference date's month."""
        end = self.reference_date.replace(day=1) - timedelta(days=1)
        return end.replace(day=1), end


@cache
def load_model(path: Path = METRICS_PATH) -> SemanticModel:
    raw = yaml.safe_load(Path(path).read_text())
    metrics = {}
    for name, cfg in raw["metrics"].items():
        metrics[name] = Metric(
            name=name,
            domain=cfg["domain"],
            owner=cfg["owner"],
            description=" ".join(cfg["description"].split()),
            unit=cfg["unit"],
            dimensions=dict(cfg.get("dimensions") or {}),
            default_grain=cfg["default_grain"],
            type=cfg.get("type", "simple"),
            model=cfg.get("model"),
            expression=cfg.get("expression"),
            time=cfg.get("time"),
            filters=tuple(cfg.get("filters") or ()),
            numerator=cfg.get("numerator"),
            denominator=cfg.get("denominator"),
        )
    model = SemanticModel(
        reference_date=date.fromisoformat(raw["reference_date"]),
        default_period=raw["default_period"],
        metrics=metrics,
    )
    for m in metrics.values():  # ratio components must exist and support the dimensions
        if m.type == "ratio":
            for part in (m.numerator, m.denominator):
                missing = set(m.dimensions) - set(model.metric(part).dimensions)
                if missing:
                    raise QueryError(f"{m.name}: {part} lacks dimensions {missing}")
    return model


@dataclass(frozen=True)
class MetricQuery:
    metric: str
    start: str | None = None  # ISO dates, inclusive; both None = the default period
    end: str | None = None
    dimensions: list[str] = field(default_factory=list)
    filters: dict[str, str | list[str]] = field(default_factory=dict)  # dimension -> value(s)
    grain: str = "total"


@dataclass(frozen=True)
class CompiledQuery:
    sql: str
    params: list | dict  # positional (DuckDB `?`) or named (Databricks `:name`)
    start: date
    end: date
    used_default_period: bool


@dataclass(frozen=True)
class QueryResult:
    query: MetricQuery
    compiled: CompiledQuery
    columns: list[str]
    rows: list[dict]

    @property
    def total(self) -> float | None:
        """The single value of an ungrouped query (None when grouped or empty)."""
        if len(self.rows) == 1 and set(self.columns) <= {"value", "numerator", "denominator"}:
            return self.rows[0]["value"]
        return None


# --- compiling -------------------------------------------------------------------------------
def _period(q: MetricQuery, model: SemanticModel) -> tuple[date, date, bool]:
    if q.start is None and q.end is None:
        start, end = model.default_window()
        return start, end, True
    if q.start is None or q.end is None:
        raise QueryError("give both start and end, or neither (default period)")
    try:
        start, end = date.fromisoformat(q.start), date.fromisoformat(q.end)
    except ValueError as exc:
        raise QueryError(f"dates must be YYYY-MM-DD: {exc}") from None
    if start > end:
        raise QueryError(f"start {start} is after end {end}")
    return start, end, False


def _simple_select(
    m: Metric, q: MetricQuery, start: date, end: date
) -> tuple[str, list, list[str]]:
    """SELECT for one simple metric. Returns sql, params and the key column names."""
    keys, select, where, params = [], [], [f"{m.time} between ? and ?"], [start, end]
    if q.grain != "total":
        select.append(f"date_trunc('{q.grain}', {m.time})::date as period")
        keys.append("period")
    for dim in q.dimensions:
        select.append(f"{m.dimensions[dim]} as {dim}")
        keys.append(dim)
    where += [f"({f})" for f in m.filters]
    for dim, value in sorted(q.filters.items()):
        values = value if isinstance(value, list) else [value]
        where.append(f"cast({m.dimensions[dim]} as varchar) in ({', '.join('?' * len(values))})")
        params += [str(v) for v in values]
    select.append(f"{m.expression} as value")
    sql = f"select {', '.join(select)}\nfrom {m.model}\nwhere {' and '.join(where)}"
    if keys:
        sql += f"\ngroup by {', '.join(keys)}"
    return sql, params, keys


def validate(q: MetricQuery, model: SemanticModel) -> tuple[Metric, date, date, bool]:
    """Checks shared by both engines: certified metric, allowed dimensions, grain, period."""
    m = model.metric(q.metric)
    if q.grain not in GRAINS:
        raise QueryError(f"grain must be one of {GRAINS}")
    for dim in [*q.dimensions, *q.filters]:
        if dim not in m.dimensions:
            raise QueryError(
                f"{q.metric} cannot be sliced by {dim!r}; allowed: {sorted(m.dimensions)}"
            )
    start, end, used_default = _period(q, model)
    return m, start, end, used_default


def compile_query(q: MetricQuery, model: SemanticModel | None = None) -> CompiledQuery:
    model = model or load_model()
    m, start, end, used_default = validate(q, model)

    if m.type == "simple":
        sql, params, keys = _simple_select(m, q, start, end)
    else:
        num_sql, num_params, keys = _simple_select(model.metric(m.numerator), q, start, end)
        den_sql, den_params, _ = _simple_select(model.metric(m.denominator), q, start, end)
        join = f"full outer join den using ({', '.join(keys)})" if keys else "cross join den"
        key_cols = "".join(f"{k}, " for k in keys)
        sql = (
            f"with num as (\n{num_sql}\n), den as (\n{den_sql}\n)\n"
            f"select {key_cols}num.value / nullif(den.value, 0) as value, "
            f"num.value as numerator, den.value as denominator\n"
            f"from num {join}"
        )
        params = num_params + den_params
    if keys:
        sql += f"\norder by {', '.join(keys)}"
    return CompiledQuery(
        sql=sql, params=params, start=start, end=end, used_default_period=used_default
    )


# --- running ---------------------------------------------------------------------------------
def run(q: MetricQuery, warehouse: Path = WAREHOUSE) -> QueryResult:
    """Run on DuckDB (default) or, with FLYWHEEL_ENGINE=databricks, on the UC metric views."""
    if os.environ.get("FLYWHEEL_ENGINE", "duckdb").lower() == "databricks":
        from semantic.databricks import backend

        return backend.run(q)
    import duckdb  # imported here: the Databricks path must not need DuckDB

    compiled = compile_query(q)
    with duckdb.connect(str(warehouse), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        cursor = con.execute(compiled.sql, compiled.params)
        columns = [d[0] for d in cursor.description]
        rows = [dict(zip(columns, _plain(r), strict=True)) for r in cursor.fetchall()]
    return QueryResult(query=q, compiled=compiled, columns=columns, rows=rows)


def fmt(value: float | None) -> str:
    """Readable number: thousands separators for big values, 4 significant digits otherwise."""
    if value is None:
        return "n/a"
    return f"{value:,.0f}" if abs(value) >= 1000 else f"{value:.4g}"


def _plain(row: tuple) -> list:
    """JSON-friendly values: dates as ISO strings, floats kept exact."""
    return [v.isoformat() if isinstance(v, date) else v for v in row]
