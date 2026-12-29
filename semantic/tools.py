"""The agent's tools: three read tools over the semantic layer, plus submit_answer.

There is no SQL tool. A domain agent can only list its certified metrics, read their
definitions, and run `query_metric`, which goes through query_builder (ADR 0018).
Every query result gets an id; the final answer must cite query ids, and each number
it reports is checked against that result (semantic/agent.py), so a number the model
invents or miscopies is caught.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from semantic.query_builder import GRAINS, MetricQuery, QueryError, QueryResult, load_model, run
from semantic.tiers import QUESTION_KINDS


def tool_definitions(domain_metrics: list[str]) -> list[dict]:
    return [
        {
            "name": "list_metrics",
            "description": "List the certified metrics this agent may use.",
            "input_schema": {"type": "object", "properties": {}, "additionalProperties": False},
        },
        {
            "name": "describe_metric",
            "description": "One metric: description, unit, allowed dimensions, owner.",
            "strict": True,
            "input_schema": {
                "type": "object",
                "properties": {"metric": {"type": "string", "enum": domain_metrics}},
                "required": ["metric"],
                "additionalProperties": False,
            },
        },
        {
            "name": "query_metric",
            "description": (
                "Compute a certified metric. Dates are inclusive ISO dates (YYYY-MM-DD); omit "
                "both start and end to use the default period. Filters: e.g. "
                '[{"dimension": "platform", "values": ["meta_ads"]}]. '
                "Returns a query_id and rows with `value`."
            ),
            "strict": True,
            "input_schema": {
                "type": "object",
                "properties": {
                    "metric": {"type": "string", "enum": domain_metrics},
                    "start": {"type": ["string", "null"]},
                    "end": {"type": ["string", "null"]},
                    "dimensions": {"type": "array", "items": {"type": "string"}},
                    "filters": {
                        "type": "array",
                        "description": "Each item keeps rows whose dimension is one of values.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "dimension": {"type": "string"},
                                "values": {"type": "array", "items": {"type": "string"}},
                            },
                            "required": ["dimension", "values"],
                            "additionalProperties": False,
                        },
                    },
                    "grain": {"type": "string", "enum": list(GRAINS)},
                },
                "required": ["metric", "start", "end", "dimensions", "filters", "grain"],
                "additionalProperties": False,
            },
        },
        {
            "name": "submit_answer",
            "description": (
                "Finish: give the answer. Every number must come from a query_metric result "
                "and cite its query_id. Call this exactly once, as your last action."
            ),
            "strict": True,
            "input_schema": {
                "type": "object",
                "properties": {
                    "answer": {"type": "string", "description": "Short plain-English answer."},
                    "values": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "query_id": {"type": "string"},
                                "label": {"type": "string"},
                                "value": {"type": "number"},
                            },
                            "required": ["query_id", "label", "value"],
                            "additionalProperties": False,
                        },
                    },
                    "assumptions": {"type": "array", "items": {"type": "string"}},
                    "question_kind": {"type": "string", "enum": list(QUESTION_KINDS)},
                    "period_explicit": {
                        "type": "boolean",
                        "description": "True only if the question named an absolute period.",
                    },
                    "covered": {
                        "type": "boolean",
                        "description": "False if no certified metric answers the question.",
                    },
                },
                "required": [
                    "answer",
                    "values",
                    "assumptions",
                    "question_kind",
                    "period_explicit",
                    "covered",
                ],
                "additionalProperties": False,
            },
        },
    ]


@dataclass
class ToolSession:
    """Executes tool calls for one agent run and remembers every query result."""

    domain_metrics: list[str]
    results: dict[str, QueryResult] = field(default_factory=dict)

    def execute(self, name: str, args: dict) -> tuple[str, bool]:
        """Returns (content, is_error)."""
        model = load_model()
        try:
            if name == "list_metrics":
                return json.dumps(
                    [
                        {"name": m, "description": model.metric(m).description}
                        for m in self.domain_metrics
                    ]
                ), False
            if name == "describe_metric":
                return json.dumps(model.metric(args["metric"]).public()), False
            if name == "query_metric":
                if args["metric"] not in self.domain_metrics:
                    raise QueryError(f"{args['metric']} is not one of this agent's metrics")
                q = MetricQuery(
                    metric=args["metric"],
                    start=args.get("start"),
                    end=args.get("end"),
                    dimensions=list(args.get("dimensions") or []),
                    filters={f["dimension"]: f["values"] for f in args.get("filters") or []},
                    grain=args.get("grain") or "total",
                )
                result = run(q)
                query_id = f"q{len(self.results) + 1}"
                self.results[query_id] = result
                return json.dumps(
                    {
                        "query_id": query_id,
                        "period": [
                            result.compiled.start.isoformat(),
                            result.compiled.end.isoformat(),
                        ],
                        "used_default_period": result.compiled.used_default_period,
                        "unit": model.metric(q.metric).unit,
                        "rows": result.rows[:200],
                        "truncated": len(result.rows) > 200,
                    },
                    default=str,
                ), False
        except (QueryError, KeyError) as exc:
            return f"Error: {exc}", True
        return f"Error: unknown tool {name}", True

    def value_is_backed(self, query_id: str, value: float, rel_tol: float = 0.005) -> bool:
        """True if `value` is a number from that query's rows, exactly or honestly rounded.

        Accepted: within 0.5%, or the result rounded to 2+ decimals or 3+ significant
        digits (0.9049 reported as 0.9 or 0.905), also as a percentage (0.0438 -> 4.38).
        """
        result = self.results.get(query_id)
        if result is None:
            return False
        for row in result.rows:
            for v in row.values():
                is_number = isinstance(v, (int, float)) and not isinstance(v, bool)
                if is_number and any(_same(c, value, rel_tol) for c in (v, v * 100)):
                    return True
        return False


def _same(truth: float, reported: float, rel_tol: float) -> bool:
    if truth == reported or (truth and abs(truth - reported) / abs(truth) <= rel_tol):
        return True
    if any(round(truth, d) == reported for d in range(2, 7)):
        return True
    return any(float(f"{truth:.{sig}g}") == reported for sig in range(3, 8))
