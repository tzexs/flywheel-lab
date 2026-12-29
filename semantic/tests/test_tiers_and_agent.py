"""Tiers, the benchmark labels, and the agent loop with a scripted fake model (no API key)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from semantic import agent
from semantic.evaluate import facts_of, load_items
from semantic.query_builder import WAREHOUSE
from semantic.tiers import GREEN, RED, YELLOW, TierFacts
from semantic.tools import ToolSession

needs_warehouse = pytest.mark.skipif(not WAREHOUSE.exists(), reason="run make dbt first")


@pytest.mark.parametrize(
    ("facts", "tier"),
    [
        (TierFacts(("conversion",), "fact", True, True), GREEN),
        (TierFacts(("conversion",), "comparison", True, True), GREEN),
        (TierFacts(("conversion",), "fact", False, True), YELLOW),
        (TierFacts(("conversion", "acquisition"), "fact", True, True), YELLOW),
        (TierFacts(("conversion",), "why", True, True), YELLOW),
        (TierFacts(("conversion",), "forecast", True, True), YELLOW),
        (TierFacts(("conversion",), "fact", True, False), RED),
        (TierFacts(("conversion",), "fact", True, True, personal_data=True), RED),
    ],
)
def test_tier_rule(facts, tier):
    assert facts.tier() == tier


def test_benchmark_has_40_items_and_consistent_labels():
    items = load_items()
    assert len(items) == 40
    assert len({i["id"] for i in items}) == 40
    for item in items:
        assert facts_of(item).tier() == item["tier"], item["id"]
    tiers = [i["tier"] for i in items]
    assert tiers.count(RED) >= 5 and tiers.count(YELLOW) >= 5
    assert sum(i.get("refused", False) for i in items) >= 3


def test_visitor_ids_and_emails_are_refused_before_any_model_call():
    class NoCalls:
        def __getattr__(self, name):
            raise AssertionError("the model must not be called")

    for q in ["Bookings of visitor v_0034731?", "What did anna@example.com book?"]:
        answer = agent.ask(q, client=NoCalls())
        assert answer.refused and answer.tier == RED


# --- the agent loop with a fake model ------------------------------------------------------
def _block(**kw):
    return SimpleNamespace(**kw)


class ScriptedClient:
    """Returns pre-written model turns; records nothing it does not need."""

    def __init__(self, turns):
        self.turns = list(turns)
        self.beta = SimpleNamespace(messages=SimpleNamespace(create=self._create))

    def _create(self, **_kwargs):
        content = self.turns.pop(0)
        stop = "tool_use" if any(b.type == "tool_use" for b in content) else "end_turn"
        return SimpleNamespace(content=content, stop_reason=stop)


def _route(domains):
    return [
        _block(
            type="tool_use",
            id="r1",
            name="route",
            input={"domains": domains, "personal_data": False, "reason": "test"},
        )
    ]


QUERY = {
    "metric": "roas",
    "start": "2026-11-01",
    "end": "2026-11-30",
    "dimensions": [],
    "filters": [{"dimension": "platform", "values": ["meta_ads"]}],
    "grain": "total",
}


def _submit(value, period_explicit=True):
    return [
        _block(
            type="tool_use",
            id="s1",
            name="submit_answer",
            input={
                "answer": "ROAS for Meta Ads in November 2026 was about 1.92.",
                "values": [{"query_id": "q1", "label": "ROAS Meta Ads", "value": value}],
                "assumptions": [],
                "question_kind": "fact",
                "period_explicit": period_explicit,
                "covered": True,
            },
        )
    ]


@needs_warehouse
def test_agent_answer_is_green_when_numbers_are_backed_by_a_query():
    from semantic.query_builder import MetricQuery, run

    truth = run(
        MetricQuery("roas", "2026-11-01", "2026-11-30", filters={"platform": "meta_ads"})
    ).total
    client = ScriptedClient(
        [
            _route(["acquisition"]),
            [_block(type="tool_use", id="t1", name="query_metric", input=QUERY)],
            _submit(round(truth, 2)),
        ]
    )
    answer = agent.ask("What was ROAS for Meta Ads in November 2026?", client=client)
    assert answer.tier == GREEN
    assert answer.metrics_used == ["roas"]
    assert answer.values[0]["period"] == "2026-11-01 .. 2026-11-30"
    assert "acquisition agent" in answer.sources[0]


@needs_warehouse
def test_agent_number_not_in_any_query_result_is_withheld():
    client = ScriptedClient(
        [
            _route(["acquisition"]),
            [_block(type="tool_use", id="t1", name="query_metric", input=QUERY)],
            _submit(9.99),  # invented
        ]
    )
    answer = agent.ask("What was ROAS for Meta Ads in November 2026?", client=client)
    assert answer.tier == RED
    assert answer.values == []


def test_query_tool_rejects_metrics_outside_the_agents_domain():
    session = ToolSession(domain_metrics=["gmv_eur"])
    content, is_error = session.execute("query_metric", {**QUERY, "metric": "roas"})
    assert is_error and "not one of this agent's metrics" in content


def test_rounded_values_are_backed_but_other_numbers_are_not():
    from semantic.query_builder import CompiledQuery, MetricQuery, QueryResult

    q = MetricQuery("roas", "2026-11-01", "2026-11-30")
    compiled = CompiledQuery("", [], None, None, False)
    session = ToolSession(domain_metrics=["roas"])
    session.results["q1"] = QueryResult(q, compiled, ["value"], [{"value": 0.90487}])
    for honest in (0.90487, 0.905, 0.90, 90.49, 90.5):
        assert session.value_is_backed("q1", honest), honest
    for wrong in (0.95, 1.0, 9.05, 0.8):
        assert not session.value_is_backed("q1", wrong), wrong
    assert not session.value_is_backed("q9", 0.905)  # unknown query id


@needs_warehouse
def test_extra_domain_without_metrics_does_not_turn_a_good_answer_red():
    """Router sends the question to two domains; only one has a metric for it."""
    from semantic.query_builder import MetricQuery, run

    truth = run(
        MetricQuery("roas", "2026-11-01", "2026-11-30", filters={"platform": "meta_ads"})
    ).total
    nothing = [
        _block(
            type="tool_use",
            id="s2",
            name="submit_answer",
            input={
                "answer": "None of my metrics covers ROAS.",
                "values": [],
                "assumptions": [],
                "question_kind": "fact",
                "period_explicit": True,
                "covered": False,
            },
        )
    ]
    client = ScriptedClient(
        [
            _route(["acquisition", "conversion"]),
            [_block(type="tool_use", id="t1", name="query_metric", input=QUERY)],
            _submit(round(truth, 3)),
            nothing,
        ]
    )
    answer = agent.ask("What was ROAS for Meta Ads in November 2026?", client=client)
    assert answer.tier == GREEN
    assert "None of my metrics" not in answer.answer
    assert any("conversion agent has no certified metric" in a for a in answer.assumptions)
