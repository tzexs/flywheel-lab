# 0009 — LLM-drafted column docs, reviewed by humans

**Status:** accepted (phase 2)

## Context
Every mart column must be described. Writing descriptions is slow, so they get
skipped. An LLM can draft them from the model SQL and YAML, but a confident,
wrong description is worse than none: analysts trust docs.

## Decision
- `scripts/draft_column_docs.py` (`make dbt-docs-draft`) finds columns the
  warehouse produces that have no description, sends each model's SQL + YAML to
  the model in `FLYWHEEL_LLM_MODEL` (default `claude-opus-5-5`) with structured
  output (a pydantic schema), and writes drafts plus a confidence level to
  `dbt/column_docs_review.yml`.
- **It never edits model YAML.** A person reviews, fixes and copies drafts over.
- The prompt asks the model to use only the SQL it was given and to flag
  unclear columns instead of guessing. Refusals and API errors leave a "write
  by hand" note instead of failing the run. `--dry-run` lists gaps without any
  API call.

## Alternatives considered
- *Write drafts straight into YAML*: fastest, but turns review into an optional
  step that will be skipped.
- *No LLM*: fine, but the gap list (staging and intermediate) is long.

## Consequences
- Tested with a fake client (gap detection, prompt contents, refusal handling);
  the live API path needs credentials and was not run during phase 2.
- Marts are fully documented by hand; current gaps are staging/intermediate.
