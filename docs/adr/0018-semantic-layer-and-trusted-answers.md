# 0018 — A certified-metric semantic layer: the agents can only ask, never write SQL

**Status:** accepted (phase 5)

## Context
The GetYourGuide conversational analytics post describes the goal: answer data questions in natural language, in a way people can trust. The main risk with LLMs on data is a confident, wrong number:
- invented SQL joins;
- a metric defined differently from the finance dashboard;
- a figure the model simply made up.

## Decision
- **Certified metrics in one YAML file** (`semantic/metrics.yml`). Each metric has a name, description, owner, domain, base model, aggregate expression, time column, allowed dimensions, default grain and fixed filters.
  - Ratio metrics (ROAS, CAC) are defined as `numerator / denominator` of two other metrics. They are always computed as a ratio of sums, never as an average of daily ratios.
  - A dimension name can map to different columns per model. For example, `platform` is `attributed_platform` in attribution and `platform` in ad spend.
- **A deterministic compiler** (`semantic/query_builder.py`). It turns (metric, dimensions, filters, period, grain) into SQL over the DuckDB marts. It refuses unknown metrics, dimensions and grains, binds filter values as parameters, and runs read-only. It is unit-tested without any LLM.
- **Agents get no SQL tool.** Each domain agent (YAML in `semantic/agents/`: prompt, allowed metrics, examples, edge cases, a version) has four tools:
  - `list_metrics`, `describe_metric` and `query_metric`, restricted to its own metrics;
  - `submit_answer`, a strict schema.
  A router picks one or more domains.
- **Numbers are verified, not trusted.** `query_metric` returns a `query_id`, and `submit_answer` must cite one for every value. If a reported value matches no number in that query's rows (within rounding), the answer is withheld and marked RED.
- **The confidence tier is a rule, not the model's opinion** (`semantic/tiers.py`). The model only reports facts: domains, question kind, whether the period was absolute, whether a metric covered it. The function then decides:
  - RED if the question involves personal data or no certified metric covers it;
  - YELLOW if it crosses domains, is a why or forecast question, or the period was relative or missing;
  - GREEN otherwise.
- **Privacy guard before any model call.** A regex catches visitor ids and email addresses. The router also flags questions about individuals.
- **Relative dates** resolve against a fixed reference date (2026-11-30, the day after the data window), so answers and the benchmark are reproducible.
- **Benchmark** (`semantic/benchmark.yaml`): 40 questions with the expected metric query and tier. Expected numbers are computed by `query_builder` when the evaluation runs, never typed by hand.
  - The deterministic part always runs: every query returns a number, and the labelled facts give the labelled tier.
  - The LLM part runs only with `ANTHROPIC_API_KEY`, and fails below 90%.
- **Model:** `FLYWHEEL_LLM_MODEL`, default `claude-opus-5-5`, through a manual tool-use loop. Server-side refusal fallbacks are enabled (beta `server-side-fallback-2026-07-01`, `fallbacks="default"`).

## Alternatives considered
- *Text-to-SQL over the warehouse schema*: more flexible, but each answer is a new, unreviewed query. Trust then depends on the model getting joins and definitions right every time.
- *dbt Semantic Layer / MetricFlow, or warehouse semantic views* (Snowflake semantic views, Databricks metric views): the production choice. `metrics.yml` is a deliberately small version of the same idea, so every line can be explained. See "Limitations" in the README.
- *Asking the model for a confidence score*: models are poorly calibrated. A rule over explicit facts is auditable.

## Consequences
- The agents can only answer what certified metrics cover. "Retention by acquisition channel" is RED until someone certifies such a metric. That is a feature: the gap becomes a backlog item, not a guess.
- The tier still depends on the model classifying the question correctly (kind, absolute period). The benchmark measures exactly that.
- LLM benchmark: run 1: 35/40 = 88% (all misses were over-cautious RED, never a wrong number); after fixing the agent instructions, run 2: 39/40 = 98% (`claude-opus-5-5`, ~US$ 1.50 per run). The last miss (g16) is fixed and covered by a scripted-model test, not yet re-measured with the LLM.
