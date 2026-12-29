"""Router + domain agents (Anthropic tool use) on top of the deterministic semantic layer.

    question -> privacy guard -> router (which domains?) -> one agent per domain
             -> answers merged -> confidence tier from TierFacts (semantic/tiers.py)

- Agent configs (system prompt, allowed metrics, examples, edge cases) are versioned
  YAML files in semantic/agents/.
- An agent's tools are list_metrics, describe_metric, query_metric and submit_answer
  (semantic/tools.py). No SQL, no other data access.
- Every number in a submitted answer must match a query result it cites; otherwise the
  answer is marked "not covered" (RED) instead of showing an unbacked number.
- The model is FLYWHEEL_LLM_MODEL (default claude-opus-5-5). Credentials (ANTHROPIC_API_KEY
  or an `ant auth login` profile) are needed only here, never by query_builder or tests.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import asdict, dataclass, field
from functools import cache
from pathlib import Path

import yaml

from semantic.query_builder import fmt, load_model
from semantic.tiers import RED, TierFacts
from semantic.tools import ToolSession, tool_definitions

AGENTS_DIR = Path(__file__).with_name("agents")
DOMAINS = ("acquisition", "conversion", "retention", "experimentation")
DEFAULT_MODEL = "claude-opus-5-5"
MAX_TURNS = 8

# Cheap first line of defence, before any model call: visitor ids and email addresses.
PERSONAL_DATA_PATTERNS = [re.compile(r"\bv_\d{4,}\b"), re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+")]
REFUSAL = (
    "I can't answer questions about individual visitors or personal data. "
    "Certified metrics cover aggregates only."
)


@dataclass
class Answer:
    question: str
    answer: str
    tier: str
    tier_reasons: list[str]
    values: list[dict] = field(default_factory=list)  # {label, value, metric, period, filters}
    metrics_used: list[str] = field(default_factory=list)
    assumptions: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)  # "conversion agent v2: gmv_eur"
    refused: bool = False

    def as_dict(self) -> dict:
        return asdict(self)

    def render(self) -> str:
        lines = [f"[{self.tier}] {self.answer}"]
        for v in self.values:
            lines.append(f"  - {v['label']}: {fmt(v['value'])}  ({v['metric']}, {v['period']})")
        if self.assumptions:
            lines.append("Assumptions: " + "; ".join(self.assumptions))
        if self.sources:
            lines.append("Source: " + "; ".join(self.sources))
        lines.append("Why this tier: " + "; ".join(self.tier_reasons))
        return "\n".join(lines)


@cache
def agent_config(name: str) -> dict:
    return yaml.safe_load((AGENTS_DIR / f"{name}.yml").read_text())


def credentials_available() -> bool:
    """An API key, an auth token, or an `ant auth login` profile (which the SDK reads by
    itself from ~/.config/anthropic). Only checks that one exists, never reads it."""
    if os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN"):
        return True
    config = Path(os.environ.get("ANTHROPIC_CONFIG_DIR", Path.home() / ".config" / "anthropic"))
    return any((config / "credentials").glob("*.json"))


def _client():
    import anthropic  # imported here: the deterministic layer never needs the SDK

    return anthropic.Anthropic()


# Tokens used by this process (input includes cache reads/writes), for cost reporting.
USAGE = {"calls": 0, "input_tokens": 0, "output_tokens": 0}


def _create(client, **kwargs):
    """One Messages API call. Server-side fallbacks re-run a refused request on another
    model inside the same call (beta), so a safety decline does not end the answer."""
    response = client.beta.messages.create(
        model=os.environ.get("FLYWHEEL_LLM_MODEL", DEFAULT_MODEL),
        max_tokens=16000,
        output_config={"effort": "medium"},
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
        **kwargs,
    )
    usage = getattr(response, "usage", None)
    if usage is not None:
        USAGE["calls"] += 1
        USAGE["input_tokens"] += (
            (usage.input_tokens or 0)
            + (getattr(usage, "cache_read_input_tokens", 0) or 0)
            + (getattr(usage, "cache_creation_input_tokens", 0) or 0)
        )
        USAGE["output_tokens"] += usage.output_tokens or 0
    return response


# --- router ----------------------------------------------------------------------------------
ROUTE_TOOL = {
    "name": "route",
    "description": "Send the question to the domain agents that can answer it.",
    "strict": True,
    "input_schema": {
        "type": "object",
        "properties": {
            "domains": {"type": "array", "items": {"type": "string", "enum": list(DOMAINS)}},
            "personal_data": {"type": "boolean"},
            "reason": {"type": "string"},
        },
        "required": ["domains", "personal_data", "reason"],
        "additionalProperties": False,
    },
}


def route(client, question: str) -> dict:
    cfg = agent_config("router")
    response = _create(
        client,
        system=cfg["system"],
        tools=[ROUTE_TOOL],
        messages=[{"role": "user", "content": question}],
    )
    for block in response.content:
        if block.type == "tool_use" and block.name == "route":
            return dict(block.input)
    return {"domains": [], "personal_data": False, "reason": "router did not call route"}


# --- domain agent ----------------------------------------------------------------------------
def _system_prompt(domain: str) -> str:
    cfg = agent_config(domain)
    model = load_model()
    start, end = model.default_window()
    examples = "\n".join(
        f"- Q: {e['q']}\n  query_metric: {json.dumps(e['call'])}" for e in cfg["examples"]
    )
    return f"""You are the {domain} analytics agent of a travel-experiences marketplace.
All data is synthetic. Today is {model.reference_date.isoformat()} (the reference date).
Data covers 2026-09-01 .. 2026-11-29.

How to work:
- Get every number with query_metric. Never compute, estimate or recall numbers yourself,
  except simple arithmetic on returned values (say so in assumptions).
- Relative dates use the reference date: "last month" = the previous full calendar month;
  "last week" = the previous Monday..Sunday; "this month" = the reference date's month so far.
- No period given: omit start and end; the default period is {start} .. {end}. Add it to
  assumptions.
- Currency is EUR. Shares are returned as fractions (0.043 = 4.3%).
- If no certified metric answers the question, do not approximate with another metric:
  submit_answer with covered=false and say what is missing.
- Questions can span domains; other agents answer the other parts in parallel. Answer
  only the part your metrics cover and set covered=true when you answered that part.
  Use covered=false only when none of your metrics answers any part of the question.
- Forecasts: never predict a number. Query the recent actuals a forecast would start
  from, say that you do not forecast, and set question_kind="forecast", covered=true.
- question_kind: "fact" (a number), "comparison" (numbers side by side), "why" (causes,
  explanations, causal claims) or "forecast" (future values).
- period_explicit=true only when the question names an absolute period (a month with its
  year, or dates). Relative periods ("last month") and missing periods are false.
- Finish with exactly one submit_answer call. Keep `answer` to 1-3 sentences.

Domain instructions:
{cfg["instructions"]}
Examples:
{examples}
"""


def run_domain_agent(client, domain: str, question: str) -> tuple[dict | None, ToolSession]:
    cfg = agent_config(domain)
    session = ToolSession(domain_metrics=list(cfg["metrics"]))
    tools = tool_definitions(session.domain_metrics)
    messages: list = [{"role": "user", "content": question}]
    for _ in range(MAX_TURNS):
        response = _create(client, system=_system_prompt(domain), tools=tools, messages=messages)
        messages.append({"role": "assistant", "content": response.content})
        if response.stop_reason == "refusal":
            return None, session
        tool_uses = [b for b in response.content if b.type == "tool_use"]
        submitted = next((b for b in tool_uses if b.name == "submit_answer"), None)
        if submitted is not None:
            return dict(submitted.input), session
        if not tool_uses:  # ended without submitting
            return None, session
        results = []
        for block in tool_uses:
            content, is_error = session.execute(block.name, dict(block.input))
            results.append(
                {
                    "type": "tool_result",
                    "tool_use_id": block.id,
                    "content": content,
                    "is_error": is_error,
                }
            )
        messages.append({"role": "user", "content": results})
    return None, session


# --- the whole question ----------------------------------------------------------------------
def ask(question: str, client=None) -> Answer:
    if any(p.search(question) for p in PERSONAL_DATA_PATTERNS):
        facts = TierFacts((), "fact", False, covered=False, personal_data=True)
        return Answer(question, REFUSAL, facts.tier(), facts.reasons(), refused=True)

    client = client or _client()
    routing = route(client, question)
    domains = tuple(d for d in routing["domains"] if d in DOMAINS)
    if routing["personal_data"]:
        facts = TierFacts(domains, "fact", False, covered=False, personal_data=True)
        return Answer(question, REFUSAL, facts.tier(), facts.reasons(), refused=True)
    if not domains:
        facts = TierFacts((), "fact", False, covered=False)
        return Answer(
            question,
            "No certified metric covers this question, so I can't answer it with certified data.",
            facts.tier(),
            facts.reasons(),
        )

    texts, values, metrics, assumptions, sources = [], [], [], [], []
    kinds, explicit, covered = [], True, True
    answering = []  # domains whose agent answered a part of the question
    for domain in domains:
        submitted, session = run_domain_agent(client, domain, question)
        if submitted is None:
            covered = False
            texts.append(f"The {domain} agent could not produce a checked answer.")
            continue
        backed = all(
            session.value_is_backed(v["query_id"], v["value"]) for v in submitted["values"]
        )
        if not backed:  # a number that no query returned: never show it
            covered = False
            texts.append(f"The {domain} agent's numbers did not match its queries; withheld.")
            continue
        if not submitted["covered"] and not submitted["values"] and len(domains) > 1:
            # The router added a domain that has nothing for this question. Say so, but
            # don't let it turn the other agents' checked answer into a refusal.
            assumptions.append(f"The {domain} agent has no certified metric for this question.")
            continue
        answering.append(domain)
        covered &= submitted["covered"]
        explicit &= submitted["period_explicit"]
        kinds.append(submitted["question_kind"])
        texts.append(submitted["answer"])
        assumptions += submitted["assumptions"]
        used = []
        for v in submitted["values"]:
            result = session.results[v["query_id"]]
            q = result.query
            used.append(q.metric)
            values.append(
                {
                    "label": v["label"],
                    "value": v["value"],
                    "metric": q.metric,
                    "period": f"{result.compiled.start} .. {result.compiled.end}",
                    "filters": q.filters,
                    "dimensions": q.dimensions,
                    "query_id": v["query_id"],
                }
            )
        used = sorted(set(used))
        metrics += used
        version = agent_config(domain).get("version")
        sources.append(f"{domain} agent v{version}: {', '.join(used) or 'no metric'}")

    kind = next((k for k in ("forecast", "why", "comparison") if k in kinds), "fact")
    covered = covered and bool(answering)
    facts = TierFacts(tuple(answering) or domains, kind, explicit, covered)
    tier = facts.tier()
    if tier == RED and not values:
        texts.append("It cannot be answered with certified data.")
    return Answer(
        question=question,
        answer=" ".join(texts),
        tier=tier,
        tier_reasons=facts.reasons(),
        values=values,
        metrics_used=sorted(set(metrics)),
        assumptions=assumptions,
        sources=sources,
    )
