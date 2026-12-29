"""CLI: `make ask Q="What was ROAS for Meta Ads last month?"`.

    uv run python -m semantic.ask "question"          # needs ANTHROPIC_API_KEY
    uv run python -m semantic.ask --query roas --start 2026-11-01 --end 2026-11-30 \
        --dimension platform                           # no LLM: the deterministic layer
"""

from __future__ import annotations

import argparse
import json
import os

from semantic.query_builder import MetricQuery, compile_query, run


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("question", nargs="?")
    parser.add_argument("--query", help="run a certified metric directly, without the LLM")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--dimension", action="append", default=[])
    parser.add_argument("--filter", action="append", default=[], help="dimension=value")
    parser.add_argument("--grain", default="total")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    if args.query:
        q = MetricQuery(
            metric=args.query,
            start=args.start,
            end=args.end,
            dimensions=args.dimension,
            filters=dict(f.split("=", 1) for f in args.filter),
            grain=args.grain,
        )
        if os.environ.get("FLYWHEEL_ENGINE", "duckdb").lower() == "databricks":
            from semantic.databricks.backend import compile_query as compile_on_databricks

            print(compile_on_databricks(q).sql, "\n")
        else:
            print(compile_query(q).sql, "\n")
        for row in run(q).rows:
            print(row)
        return

    if not args.question:
        parser.error("give a question, or --query METRIC")
    from semantic.agent import USAGE, ask, credentials_available

    if not credentials_available():
        raise SystemExit(
            "No Anthropic credentials: set ANTHROPIC_API_KEY (see .env.example) or run "
            "`ant auth login`. Without them, use: python -m semantic.ask --query <metric> ..."
        )

    answer = ask(args.question)
    print(json.dumps(answer.as_dict(), indent=2, default=str) if args.json else answer.render())
    print(
        f"(LLM usage: {USAGE['calls']} calls, {USAGE['input_tokens']:,} input tokens, "
        f"{USAGE['output_tokens']:,} output tokens)"
    )


if __name__ == "__main__":
    main()
