"""The dbt macros that differ per engine give the same answers on both engines.

The `databricks__` versions are rendered from dbt/macros/*.sql and run on local Spark SQL
(Databricks SQL is Spark SQL for these functions: slice, transform, aggregate, array_sort,
pmod, date_add, bool_or). The `default__` versions run on DuckDB. No workspace needed.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import jinja2
import pytest

MACROS = Path(__file__).resolve().parents[2] / "dbt" / "macros"

LABELS = {  # same fixtures as the dbt unit test ndcg_at_10_matches_the_python_definition
    "perfect": [3, 2, 1, 0, 0, 0, 0, 0, 0, 0],
    "all_zero": [0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    "one_at_4": [0, 0, 0, 1, 0, 0, 0, 0, 0, 0],
    "mixed": [1, 3, 0, 0, 0, 0, 0, 0, 0, 2],
    "long": [0, 1, 2, 3, 0, 0, 1, 0, 0, 0, 3, 3],  # > k labels: only the top 10 count
}
EXPECTED = {"perfect": 1.0, "all_zero": 0.0, "one_at_4": 0.430677, "mixed": 0.668992}


def render(expr: str, engine: str) -> str:
    """Render a macro call the way dbt would, with adapter.dispatch picking engine__ macros.

    For macros that return SQL text, dbt's `return(x)` is the same as rendering x, so the
    stand-in below just returns its argument.
    """
    source = "".join(p.read_text() for p in [MACROS / "ndcg.sql", MACROS / "cross_engine.sql"])
    env = jinja2.Environment()
    holder = {}

    class Adapter:
        @staticmethod
        def dispatch(name):
            mod = holder["module"]
            return getattr(mod, f"{engine}__{name}", None) or getattr(mod, f"default__{name}")

    env.globals.update(adapter=Adapter, target={"type": engine, "name": engine})
    env.globals["return"] = lambda value: value
    holder["module"] = env.from_string(source).make_module()
    for name in dir(holder["module"]):
        if not name.startswith("_"):
            env.globals[name] = getattr(holder["module"], name)
    return " ".join(str(env.from_string("{{ " + expr + " }}").render()).split())


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .appName("sql-dialect-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


def _duckdb_ndcg() -> dict[str, float]:
    sql = render("ndcg_at_k('labels', 10)", "default")
    con = duckdb.connect()
    rows = []
    for rid, labels in LABELS.items():
        rows.append(
            con.execute(
                f"select ? as id, {sql} from (select cast(? as tinyint[]) as labels)",
                [rid, labels],
            ).fetchone()
        )
    return {r[0]: r[1] for r in rows}


def test_ndcg_is_the_same_on_duckdb_and_spark_sql(spark):
    sql = render("ndcg_at_k('labels', 10)", "databricks")
    assert "aggregate(" in sql and "list_" not in sql
    df = spark.createDataFrame(
        [(k, v) for k, v in LABELS.items()], "id string, labels array<tinyint>"
    )
    df.createOrReplaceTempView("t")
    spark_values = {r.id: r.ndcg for r in spark.sql(f"select id, {sql} as ndcg from t").collect()}
    duck_values = _duckdb_ndcg()
    for rid in LABELS:
        assert spark_values[rid] == pytest.approx(duck_values[rid], abs=1e-9), rid
    for rid, value in EXPECTED.items():
        assert spark_values[rid] == pytest.approx(value, abs=1e-6), rid


def test_add_days_and_hash_bucket_render_valid_spark_sql(spark):
    add = render("add_days(\"date'2026-11-25'\", 7)", "databricks")
    bucket = render("hash_bucket('v')", "databricks")
    row = spark.sql(
        f"select {add} as d, min({bucket}) as lo, max({bucket}) as hi "
        "from (select concat('v_', cast(id as string)) as v from range(5000))"
    ).first()
    assert str(row.d) == "2026-12-02"
    assert row.lo >= 0 and row.hi <= 99  # pmod keeps Spark's signed hash in 0..99


def test_portable_sql_used_in_the_models_runs_on_spark(spark):
    """bool_or, count(*) filter, date_trunc week, datediff: written once, both engines."""
    row = spark.sql(
        """
        select
            bool_or(x between 1 and 7)                         as any_d7,
            count(*) filter (where x > 2)                      as n_gt_2,
            cast(date_trunc('week', date'2026-11-26') as date) as monday,
            datediff(date'2026-11-26', date'2026-11-01')       as days
        from values (0), (3), (9) as t(x)
        """
    ).first()
    assert row.any_d7 is True and row.n_gt_2 == 2
    assert str(row.monday) == "2026-11-23" and row.days == 25
