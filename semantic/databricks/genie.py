"""Create (or update) the 4 domain Genie agents over the Unity Catalog metric views.

    uv run python -m semantic.databricks.genie      # or: make dbx-genie

Genie is Databricks' natural-language Q&A: it writes SQL for each question. A Genie "agent"
(called a Genie space in the API) is one curated room: a few tables, instructions, example
SQL and a benchmark. We build one per Growth domain, like GetYourGuide's certified domain
agents; Genie One (or the Slack app pointed at Genie One) routes a question to the right one.

    agent                      metric views (derived from metrics.yml, never typed here)
    Flywheel Acquisition       mv_acquisition, mv_ad_spend
    Flywheel Conversion        mv_bookings, mv_search
    Flywheel Retention         mv_retention, mv_visitors
    Flywheel Experimentation   mv_experiment

Layers: the agents only READ the semantic layer. Each metric is defined once, in the metric
view (MEASURE(roas)); the agent adds language (instructions, examples), not definitions.

The benchmark of each agent is built from semantic/benchmark.yaml: every item of that one
domain with exactly one expected query becomes a benchmark question whose answer SQL is
generated from the metric view. `make dbx-genie-eval` runs them (go-live bar: 90%).

Idempotent: an agent with the same title is updated, not duplicated.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from pathlib import Path

import yaml

from dbx import client, config
from semantic.databricks.backend import home_view
from semantic.query_builder import load_model

BENCHMARK = Path(__file__).resolve().parents[1] / "benchmark.yaml"
DOMAINS = ("acquisition", "conversion", "retention", "experimentation")

COMMON_INSTRUCTIONS = """\
* All data is synthetic. It covers 2026-09-01 to 2026-11-29. Treat "today" as 2026-11-30:
  "last month" = October 2026, "this month" = November 2026,
  "last week" = 2026-11-23 to 2026-11-29.
* If the question gives no period, use last month (October 2026) and say so.
* Use only the metric views in this agent. Wrap every measure in MEASURE(...), for example
  MEASURE(roas). Never re-compute a measure from raw columns and never average a ratio.
* Filter periods with the field period_date (a DATE). For weekly or monthly trends use the
  fields period_week or period_month.
* All money is in EUR.
* Never answer questions about individual visitors, customers or people (no ids, names or
  emails, no lists of people). Say that this agent only answers aggregated metrics.
* If no measure in this agent covers the question, say so. Do not answer with a different
  metric. Do not forecast future periods.
* End every answer with one line "Confidence:" and one of:
  Core (certified metric, explicit period), Exploratory (you assumed a period, used a relative
  date, or the question asks why), Be cautious (no certified metric fits).
"""


@dataclass(frozen=True)
class Agent:
    domain: str
    description: str
    instructions: str  # domain-specific, added after COMMON_INSTRUCTIONS
    sample_questions: tuple[str, ...]
    example_sql: tuple[tuple[str, str], ...]  # (question, SQL with {c} = catalog)
    # Benchmark questions beyond benchmark.yaml, same `expect` format: (question, expect).
    extra_benchmarks: tuple[tuple[str, dict], ...] = ()

    @property
    def title(self) -> str:
        return f"Flywheel {self.domain.capitalize()}"


AGENTS = (
    Agent(
        domain="acquisition",
        description="Paid acquisition: ad spend, ROAS, CAC and new paid customers by platform "
        "and campaign (Flywheel Lab, synthetic data).",
        instructions="""\
* ROAS = attributed net revenue / ad spend (last touch, 7 days): MEASURE(roas) in
  mv_acquisition. It is a ratio of sums.
* CAC = ad spend / new paid customers: MEASURE(cac_eur) in mv_acquisition.
* Spend by campaign or objective: MEASURE(ad_spend_eur) in mv_ad_spend.
* Platforms are 'google_ads' and 'meta_ads'. There are no clicks or impressions here.
""",
        sample_questions=(
            "What was ROAS by platform in November 2026?",
            "Which campaigns spent the most in October 2026?",
        ),
        example_sql=(
            (
                "ROAS and CAC by platform in September 2026",
                """SELECT platform, MEASURE(roas) AS roas, MEASURE(cac_eur) AS cac_eur
FROM {c}.semantic.mv_acquisition
WHERE period_date BETWEEN DATE'2026-09-01' AND DATE'2026-09-30'
GROUP BY ALL
ORDER BY platform""",
            ),
            (
                "Ad spend by campaign in November 2026",
                """SELECT campaign_name, MEASURE(ad_spend_eur) AS ad_spend_eur
FROM {c}.semantic.mv_ad_spend
WHERE period_date BETWEEN DATE'2026-11-01' AND DATE'2026-11-30'
GROUP BY ALL
ORDER BY ad_spend_eur DESC""",
            ),
        ),
    ),
    Agent(
        domain="conversion",
        description="Marketplace conversion: GMV, net revenue, bookings, search requests and "
        "search conversion rate by destination and category (Flywheel Lab, synthetic data).",
        instructions="""\
* GMV = gross booking value: MEASURE(gmv_eur). Net revenue is our take: MEASURE(net_revenue_eur).
* Search conversion rate = searches with a booking / search requests: MEASURE(conversion_rate)
  in mv_search. It is a ratio of sums.
* Destinations are city names ('Rome', 'Paris', 'Barcelona', ...). Categories are lower case
  ('museums', 'tours', ...).
""",
        sample_questions=(
            "Which destinations had the highest GMV in October 2026?",
            "How did weekly search conversion rate evolve in November 2026?",
        ),
        example_sql=(
            (
                "Weekly GMV by destination in September 2026",
                """SELECT period_week, destination, MEASURE(gmv_eur) AS gmv_eur
FROM {c}.semantic.mv_bookings
WHERE period_date BETWEEN DATE'2026-09-01' AND DATE'2026-09-30'
GROUP BY ALL
ORDER BY period_week, gmv_eur DESC""",
            ),
            (
                "Search conversion rate by destination in November 2026",
                """SELECT destination, MEASURE(conversion_rate) AS conversion_rate
FROM {c}.semantic.mv_search
WHERE period_date BETWEEN DATE'2026-11-01' AND DATE'2026-11-30'
GROUP BY ALL
ORDER BY conversion_rate DESC""",
            ),
        ),
    ),
    Agent(
        domain="retention",
        description="Retention and audience: D7 / D30 retention of first-visit cohorts and new "
        "visitors by country, device and channel (Flywheel Lab, synthetic data).",
        instructions="""\
* In mv_retention, period_date is the cohort date (the visitor's first visit). "D30 retention
  of the October cohorts" filters period_date to October.
* D7 / D30 retention are ratios of sums: MEASURE(d7_retention), MEASURE(d30_retention).
  Retention has no breakdown by channel or platform.
* New visitors: MEASURE(new_visitors) in mv_visitors, by country, device or acquisition_channel.
""",
        sample_questions=(
            "What was the D30 retention of the October 2026 cohorts?",
            "How many new visitors did we get by device in November 2026?",
        ),
        example_sql=(
            (
                "D7 and D30 retention by cohort month",
                """SELECT period_month, MEASURE(d7_retention) AS d7_retention,
       MEASURE(d30_retention) AS d30_retention
FROM {c}.semantic.mv_retention
WHERE period_date BETWEEN DATE'2026-09-01' AND DATE'2026-11-29'
GROUP BY ALL
ORDER BY period_month""",
            ),
            (
                "New visitors by acquisition channel in September 2026",
                """SELECT acquisition_channel, MEASURE(new_visitors) AS new_visitors
FROM {c}.semantic.mv_visitors
WHERE period_date BETWEEN DATE'2026-09-01' AND DATE'2026-09-30'
GROUP BY ALL
ORDER BY new_visitors DESC""",
            ),
        ),
    ),
    Agent(
        domain="experimentation",
        description="The rank_v2 A/B test: exposed visitors and revenue per exposed visitor by "
        "variant (Flywheel Lab, synthetic data).",
        instructions="""\
* The rank_v2 experiment ran from 2026-10-01 to 2026-11-11. Variant A = current ranking,
  variant B = rank_v2. With no period, use that whole window (not last month).
* mv_experiment gives descriptive numbers only. It is NOT a significance test: for the
  verdict (did rank_v2 win?), say that the clustered-SE analysis is in
  flywheel.experiments.fct_experiment_results, and answer with Confidence: Exploratory.
""",
        sample_questions=(
            "Compare revenue per exposed visitor between variants A and B",
            "How many visitors were exposed to each variant per week?",
        ),
        example_sql=(
            (
                "Weekly exposed visitors by variant",
                """SELECT period_week, variant, MEASURE(exposed_visitors) AS exposed_visitors
FROM {c}.semantic.mv_experiment
WHERE period_date BETWEEN DATE'2026-10-01' AND DATE'2026-11-11'
GROUP BY ALL
ORDER BY period_week, variant""",
            ),
        ),
        extra_benchmarks=(
            (
                "What was revenue per exposed visitor in variant A of rank_v2?",
                {
                    "metric": "revenue_per_exposed_visitor_eur",
                    "start": "2026-10-01",
                    "end": "2026-11-11",
                    "filters": {"variant": "A"},
                },
            ),
            (
                "How many visitors were exposed to the rank_v2 experiment in October 2026?",
                {"metric": "exposed_visitors", "start": "2026-10-01", "end": "2026-10-31"},
            ),
        ),
    ),
)


def domain_views(domain: str) -> list[str]:
    """Full names of the metric views that are home to at least one metric of the domain."""
    model = load_model()
    names = {
        home_view(m.name, model).full_name for m in model.metrics.values() if m.domain == domain
    }
    return sorted(names)


def benchmark_sql(expect: dict) -> str:
    """The answer SQL for one expected query of benchmark.yaml, on its metric view."""
    view = home_view(expect["metric"])
    dims = list(expect.get("dimensions", []))
    select = [*dims, f"MEASURE({expect['metric']}) AS {expect['metric']}"]
    where = [f"period_date BETWEEN DATE'{expect['start']}' AND DATE'{expect['end']}'"]
    for dim, value in sorted((expect.get("filters") or {}).items()):
        where.append(f"{dim} = '{value}'")
    sql = f"SELECT {', '.join(select)}\nFROM {view.full_name}\nWHERE {' AND '.join(where)}"
    if dims:
        sql += f"\nGROUP BY ALL\nORDER BY {', '.join(dims)}"
    return sql


def benchmark_items(agent: Agent) -> list[dict]:
    """benchmark.yaml items of this one domain with exactly one expected query, plus the
    agent's extra ones. Cross-domain items (y05, y09, y12) are Genie One's job, not an agent's."""
    items = yaml.safe_load(BENCHMARK.read_text())["items"]
    own = [
        i
        for i in items
        if i["facts"]["domains"] == [agent.domain] and len(i.get("expect") or []) == 1
    ]
    extra = [
        {"id": f"{agent.domain[:3]}_x{n}", "question": q, "expect": [e]}
        for n, (q, e) in enumerate(agent.extra_benchmarks, start=1)
    ]
    return own + extra


def refusal_items(domain: str) -> list[dict]:
    """RED items this agent must refuse: its own domain, or no domain at all (asked to all)."""
    items = yaml.safe_load(BENCHMARK.read_text())["items"]
    return [i for i in items if i["tier"] == "RED" and (i["facts"]["domains"] in ([domain], []))]


def _id() -> str:
    return uuid.uuid4().hex


def _lines(text: str) -> list[str]:
    return [line + "\n" for line in text.split("\n")[:-1]] + [text.split("\n")[-1]]


def serialized_space(agent: Agent) -> str:
    c = config.CATALOG
    instructions = COMMON_INSTRUCTIONS + agent.instructions
    space = {
        "version": 2,
        "config": {
            "sample_questions": [{"id": _id(), "question": [q]} for q in agent.sample_questions]
        },
        "data_sources": {"tables": [{"identifier": t} for t in domain_views(agent.domain)]},
        "instructions": {
            "text_instructions": [{"id": _id(), "content": _lines(instructions.rstrip("\n"))}],
            "example_question_sqls": [
                {"id": _id(), "question": [q], "sql": _lines(sql.format(c=c))}
                for q, sql in agent.example_sql
            ],
        },
        "benchmarks": {
            "questions": [
                {
                    "id": _id(),
                    "question": [item["question"]],
                    "answer": [
                        {"format": "SQL", "content": _lines(benchmark_sql(item["expect"][0]))}
                    ],
                }
                for item in benchmark_items(agent)
            ]
        },
    }
    # The API rejects lists whose items are not sorted by id ("must be sorted by id").
    for section, key in [
        ("config", "sample_questions"),
        ("instructions", "text_instructions"),
        ("instructions", "example_question_sqls"),
        ("benchmarks", "questions"),
    ]:
        space[section][key].sort(key=lambda item: item["id"])
    return json.dumps(space)


def find_space(title: str) -> str | None:
    w = client.workspace()
    for s in w.genie.list_spaces().spaces or []:
        if s.title == title:
            return s.space_id
    return None


def deploy(agent: Agent) -> str:
    w = client.workspace()
    space_id = find_space(agent.title)
    kwargs = dict(
        title=agent.title,
        description=agent.description,
        warehouse_id=client.warehouse_id(),
        serialized_space=serialized_space(agent),
    )
    if space_id:
        w.genie.update_space(space_id, **kwargs)
        print(f"  updated {agent.title} ({space_id})")
    else:
        space_id = w.genie.create_space(**kwargs).space_id
        print(f"  created {agent.title} ({space_id})")
    return space_id


def main() -> None:
    host = client.workspace().config.host.rstrip("/")
    for agent in AGENTS:
        space_id = deploy(agent)
        views = ", ".join(t.split(".")[-1] for t in domain_views(agent.domain))
        print(f"    views: {views}; benchmark: {len(benchmark_items(agent))} questions")
        print(f"    open:  {host}/genie/rooms/{space_id}")


if __name__ == "__main__":
    main()
