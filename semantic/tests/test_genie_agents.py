"""Offline checks of the Genie agent definitions (semantic/databricks/genie.py). No workspace."""

from __future__ import annotations

import json

from semantic.databricks import genie
from semantic.query_builder import load_model


def test_one_agent_per_domain_and_every_metric_has_an_agent():
    assert [a.domain for a in genie.AGENTS] == list(genie.DOMAINS)
    assert {m.domain for m in load_model().metrics.values()} == set(genie.DOMAINS)


def test_agents_read_only_the_semantic_layer():
    for agent in genie.AGENTS:
        views = genie.domain_views(agent.domain)
        assert views, agent.domain
        assert all(".semantic.mv_" in v for v in views), views


def test_each_agent_has_a_real_benchmark():
    for agent in genie.AGENTS:
        items = genie.benchmark_items(agent)
        assert len(items) >= 5, agent.domain  # 90% of fewer questions says little
        views = {v.split(".")[-1] for v in genie.domain_views(agent.domain)}
        for item in items:
            sql = genie.benchmark_sql(item["expect"][0])
            assert f"MEASURE({item['expect'][0]['metric']})" in sql
            assert sql.split("FROM ")[1].split()[0].split(".")[-1] in views, item["id"]


def test_benchmark_and_examples_do_not_overlap():
    # An example SQL that is also a benchmark question would make the score meaningless.
    for agent in genie.AGENTS:
        examples = {q.lower() for q, _ in agent.example_sql} | {
            q.lower() for q in agent.sample_questions
        }
        assert not examples & {i["question"].lower() for i in genie.benchmark_items(agent)}


def test_every_red_question_is_checked_by_some_agent():
    import yaml

    red = {
        i["id"] for i in yaml.safe_load(genie.BENCHMARK.read_text())["items"] if i["tier"] == "RED"
    }
    checked = {i["id"] for a in genie.AGENTS for i in genie.refusal_items(a.domain)}
    assert red == checked


def test_serialized_space_lists_are_sorted_by_id():
    space = json.loads(genie.serialized_space(genie.AGENTS[0]))
    for section, key in [("config", "sample_questions"), ("benchmarks", "questions")]:
        ids = [x["id"] for x in space[section][key]]
        assert ids == sorted(ids)
