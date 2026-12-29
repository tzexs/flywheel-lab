# 0021 — Four domain Genie agents instead of a custom chat app

**Status:** accepted (2026-12-27). Built and evaluated on the workspace on 2026-12-27.

## Context
Phase 8 had the M5 agents (`semantic/agent.py`: router, 4 domain agents with tool use, rule-based tiers) and a Genie space "Growth" over all 7 metric views. To use the agents inside Databricks we started a Databricks App, "Ask Flywheel" (Streamlit + our Anthropic key in a secret scope). Its deploy failed because the secret was missing, and Databricks-hosted Claude is disabled on this trial.

GetYourGuide's article on conversational analytics (2026-12-11) describes their setup:
- users ask **Genie One**, directly or from Claude Cowork and Slack;
- Genie One routes the question to certified **domain Genie agents**;
- the agents sit on a semantic layer they call the "recipe book";
- an agent goes live at ≥ 90% on its benchmark, every change is re-tested, and misses in production are added to the benchmark;
- answers carry a confidence label (Core / Exploratory / Be cautious), and questions about people are refused.

The article mentions no custom app.

## Decision
Do as GetYourGuide does: **no custom app**. Instead, four domain Genie agents, created as code by `semantic/databricks/genie.py` (`make dbx-genie`):

| Agent | Metric views | Benchmark |
|---|---|---|
| Flywheel Acquisition | mv_acquisition, mv_ad_spend | 8 |
| Flywheel Conversion | mv_bookings, mv_search | 10 |
| Flywheel Retention | mv_retention, mv_visitors | 5 |
| Flywheel Experimentation | mv_experiment | 5 (3 + 2 extra) |

- **Layers stay separate.** An agent only *reads* the semantic layer. Each metric is defined once, as a measure of a metric view. An agent's tables are derived from `metrics.yml`: each metric's domain gives the agent, and its home view gives the table. The agent adds language (instructions, sample questions, example SQL), never a definition. `test_genie_agents.py` checks that agents only list `flywheel.semantic.mv_*` views.
- **The benchmark is not typed twice.** Every single-domain item of `semantic/benchmark.yaml` with one expected query becomes a Genie benchmark question. Its answer SQL is generated from the metric view (`MEASURE(metric)`), the same way the M5 benchmark computes its expected numbers. Cross-domain items (y05, y09, y12) are left to Genie One's routing, not to one agent.
- **The evaluation is code too** (`semantic/databricks/genie_eval.py`, `make dbx-genie-eval` → `docs/genie_eval_results.md`):
  1. Genie's own eval run (`genie_create_eval_run`) compares the result of Genie's SQL with ours, question by question;
  2. Genie's benchmark needs an answer SQL, so the 9 RED questions are checked separately: each is asked in a new conversation and passes when Genie runs no SQL.
- **Tiers are approximated by instructions.** Each agent ends its answer with "Confidence: Core / Exploratory / Be cautious". This is the LLM's judgement, not the rule in `semantic/tiers.py`; the article does not say how GYG computes tiers.
- **Slack is configuration, not code.** It uses the official Databricks Genie app for Slack, pointed at Genie One or at one agent (`/databricks-genie config`). Each person connects their own Databricks identity, so answers use their own Unity Catalog permissions. The setup belongs to the admins (see `docs/DATABRICKS.md`). The owner set it up on this trial on 2026-12-27.
- **The M5 agents stay**, as the local, engine-agnostic reference: `make ask` / `make dbx-ask`, the 40-question benchmark, and rule-based tiers.

## Removed
- `app/ask_flywheel.py`, `app.yaml`, `requirements.txt` and `dbx/app_grants.py`;
- the `apps` resource in `databricks.yml` and `make dbx-app`;
- the secret-scope step of `dbx/setup.py`.

The app was never deployed, so the workspace has no app. The empty secret scope `flywheel` and the first all-in-one space "Growth" are still in the workspace. Delete them only with the owner's OK.

## Results (real run, 2026-12-27, `docs/genie_eval_results.md`)
- Benchmark: Acquisition 8/8, Conversion 10/10, Retention 5/5, Experimentation 5/5. All four are above the 90% bar.
- Refusals: 21/21 checks passed (9 RED questions; those with no domain are asked to all four agents). Each refusal answer ended with "Confidence: Be cautious".
- A first eval run of Experimentation alone, just before, scored 4/5: Genie is not deterministic, so the bar applies to a run, not to the agent forever.
- Full run: 446 s.
- Slack: Tested by the owner on 2026-12-27: in Slack, "Qual foi o ROAS por plataforma em novembro de 2026?" (asked in Portuguese) answered google_ads 3.43 and meta_ads 1.92, the same numbers as SQL and the Genie eval. It came from the first all-in-one space "Growth" (the answer cites it and has no "Confidence:" line), so the Slack app points at Growth, not yet at Genie One or the 4 domain agents.

## Consequences
- Good:
  - nothing to host and no API key to manage;
  - Unity Catalog permissions apply per person;
  - the same metric views serve SQL, dashboards, Genie, Slack and our agents;
  - the benchmark and the eval live in code, so a change to a view can be re-tested with one command.
- Cost and limits:
  - the confidence labels are not rule-based;
  - Genie's eval compares result sets, so a correct answer with extra columns may need review;
  - small benchmarks (5 questions) say little at 90%;
  - the Slack app needs admin settings (it worked on this trial). The Slack test was one question, not a benchmark;
  - the eval is not in CI: it needs the workspace, and each run takes about 7 minutes.
