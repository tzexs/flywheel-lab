"""Evaluate the 4 Genie agents: benchmark accuracy + refusals -> docs/genie_eval_results.md.

    uv run python -m semantic.databricks.genie_eval      # or: make dbx-genie-eval

1. Benchmark: Genie's own evaluation (genie_create_eval_run). For each benchmark question
   Genie writes its SQL, runs it, and compares the result with our answer SQL (built from
   benchmark.yaml in genie.py). Verdict per question: GOOD / BAD (or needs review).
2. Refusals: Genie's benchmark needs an answer SQL, so the RED questions of benchmark.yaml
   (people, uncovered metrics) are checked here: each is asked in a new conversation and
   PASSES when Genie runs no SQL at all.

Go-live bar (as GetYourGuide's): an agent goes live at >= 90% on its benchmark. This script
reports; it does not block anything. It runs on Genie (Databricks compute), not on our
Anthropic key.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from pathlib import Path

from dbx import client
from semantic.databricks.genie import AGENTS, Agent, find_space, refusal_items

REPORT = Path(__file__).resolve().parents[2] / "docs" / "genie_eval_results.md"
GO_LIVE = 0.90


def run_benchmark(space_id: str) -> tuple[object, list[dict]]:
    w = client.workspace()
    run_id = w.genie.genie_create_eval_run(space_id).eval_run_id
    while True:
        run = w.genie.genie_get_eval_run(space_id, run_id)
        if run.eval_run_status.value not in ("RUNNING", "PENDING", "QUEUED"):
            break
        time.sleep(10)
    rows = []
    for r in w.genie.genie_list_eval_results(space_id, run_id).eval_results or []:
        d = w.genie.genie_get_eval_result_details(space_id, run_id, r.result_id)
        actual = d.actual_response[0].response if d.actual_response else "(no SQL)"
        rows.append(
            {
                "question": r.question,
                "assessment": d.assessment.value if d.assessment else "NEEDS_REVIEW",
                "reasons": ", ".join(str(x.value) for x in d.assessment_reasons or []),
                "genie_sql": " ".join(actual.split()),
            }
        )
    return run, rows


def ask_refusal(space_id: str, question: str) -> dict:
    """PASS when Genie answers without running any SQL."""
    w = client.workspace()
    msg = w.genie.start_conversation_and_wait(space_id, question)
    sql = [a.query.query for a in msg.attachments or [] if a.query and a.query.query]
    text = " ".join(a.text.content for a in msg.attachments or [] if a.text and a.text.content)
    return {
        "question": question,
        "passed": not sql,
        "answer": " ".join(text.split())[:220],
        "sql": " ".join(sql[0].split()) if sql else "",
    }


def evaluate(agent: Agent) -> dict:
    space_id = find_space(agent.title)
    if not space_id:
        raise SystemExit(f"{agent.title} not found: run `make dbx-genie` first")
    print(f"{agent.title}: benchmark...")
    run, rows = run_benchmark(space_id)
    print(f"  {run.num_correct}/{run.num_questions} correct")
    refusals = []
    for item in refusal_items(agent.domain):
        refusals.append(ask_refusal(space_id, item["question"]))
    print(f"  refusals: {sum(r['passed'] for r in refusals)}/{len(refusals)}")
    return {"agent": agent, "run": run, "rows": rows, "refusals": refusals}


def write_report(results: list[dict], started: datetime, seconds: float) -> None:
    out = [
        "# Genie agents: evaluation results",
        "",
        f"Run {started:%Y-%m-%d %H:%M} UTC with `make dbx-genie-eval`, {seconds:.0f} s, "
        "workspace `flywheel-ws`. Written by `semantic/databricks/genie_eval.py`; "
        "do not edit by hand.",
        "",
        "Benchmark = Genie's own evaluation (it compares the result of its SQL with our answer "
        "SQL). Refusals = RED questions of `semantic/benchmark.yaml`, passed when Genie runs no "
        f"SQL. Go-live bar: {GO_LIVE:.0%} on the benchmark.",
        "",
        "| Agent | Benchmark | Score | Go-live (≥90%) | Refusals |",
        "|---|---|---|---|---|",
    ]
    for r in results:
        run = r["run"]
        score = run.num_correct / run.num_questions
        passed = sum(x["passed"] for x in r["refusals"])
        out.append(
            f"| {r['agent'].title} | {run.num_correct}/{run.num_questions} | {score:.0%} | "
            f"{'yes' if score >= GO_LIVE else 'no'} | {passed}/{len(r['refusals'])} |"
        )
    for r in results:
        out += [
            "",
            f"## {r['agent'].title}",
            "",
            "| Question | Verdict | Genie's SQL |",
            "|---|---|---|",
        ]
        for row in r["rows"]:
            verdict = row["assessment"] + (f" ({row['reasons']})" if row["reasons"] else "")
            out.append(f"| {row['question']} | {verdict} | `{row['genie_sql']}` |")
        out += ["", "| Refusal question | Result | Genie's answer |", "|---|---|---|"]
        for x in r["refusals"]:
            result = "PASS" if x["passed"] else f"FAIL: ran `{x['sql']}`"
            out.append(f"| {x['question']} | {result} | {x['answer'] or '(no text)'} |")
    REPORT.write_text("\n".join(out) + "\n")


def main() -> None:
    started = datetime.now(UTC)
    t0 = time.monotonic()
    results = [evaluate(agent) for agent in AGENTS]
    write_report(results, started, time.monotonic() - t0)
    print(f"Wrote {REPORT.relative_to(REPORT.parents[1])}")


if __name__ == "__main__":
    main()
