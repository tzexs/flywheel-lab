# 0008 — Test severity for orphan ad spend (P3)

**Status:** accepted (phase 2)

## Context
About 2% of ad spend rows (44 of 2,204 with the default seed) reference
campaigns that no longer exist in the ad platform. The spend is real money and
must stay in `fct_ad_spend_daily`, or CAC and ROAS are understated. But nobody
should silently get used to the gap.

## Decision
- Keep the rows, flag them with `is_known_campaign = false`.
- `relationships` test on `fct_ad_spend_daily.campaign_id -> dim_campaigns`
  with `severity: error`, `warn_if: ">0"`, `error_if: ">100"`:
  a handful of orphans is a **warning** (the build continues and Airflow sends an
  alert from `run_results.json` in phase 3); a jump above 100 rows means
  something broke upstream and **fails** the build.

## Alternatives considered
- *Severity error at any orphan*: blocks every downstream mart for a known,
  tolerable issue; people then disable the test.
- *Drop orphan rows*: hides spend.
- *Percentage threshold*: more precise, but needs a custom test; a row count is
  easier to explain and adjust.

## Consequences
- `make dbt` reports `WARN 44` and exits 0. The threshold is a judgement call
  to revisit with the marketing team.
