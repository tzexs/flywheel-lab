# 0010 — Hand-written connectors and one repository (and what production would use)

**Status:** accepted (phase 2)

## Context
Two choices in this project differ from how a production Growth data team
would usually work, and an interviewer will reasonably ask about both:

1. **Ingestion is our own Python code** (`ingestion/connectors/`), not an
   ingestion tool. Real teams load standard SaaS APIs such as Google Ads and
   Meta Ads with a tool that already has those connectors.
2. **Everything lives in one repository.** Ingestion, dbt, orchestration,
   experimentation and agents are often split across repositories owned by
   different teams.

The spec asks for both: connectors with an `extract(start_date, end_date, state)`
interface, and one repository layout (spec sections 3 and 5, M1).

## Decision
- **Write the connectors by hand, on purpose, as a teaching device.** The point
  of `ingestion/` is to show the mechanism an ingestion tool hides:
  - incremental state per connector;
  - pagination and retries;
  - schema validation with pydantic;
  - idempotent date-range replacement in Delta (ADR 0006);
  - lineage columns (`_loaded_at`, `_source`, `_batch_id`).

  It is a small model of a tool, not a recommendation to build one.
- **Use frameworks wherever the mechanism isn't the point:**
  - dbt for transformations;
  - Airflow + Cosmos for orchestration (phase 3);
  - delta-rs for the table format;
  - FastAPI for the mock API.
- **Keep one repository, but with the boundaries a split would need.**
  - `generator/`, `ingestion/` and `dbt/` never import each other's code.
  - They meet only through data contracts:
    - landing files and `_arrivals.json`;
    - the bronze Delta tables and their columns;
    - the `FLYWHEEL_DATA_DIR` folder;
    - in phase 3, the `publish_<source>` tasks the sensors wait on.

## What production would use instead
| Concern | This project | Typical production choice |
|---|---|---|
| Standard SaaS APIs (Google Ads, Meta Ads) | Hand-written connectors | A managed tool (Fivetran, Airbyte Cloud), or a library (dlt, Airbyte self-hosted, Meltano/Singer taps) |
| Product event streams | Daily Parquet files | Event pipeline (e.g. Kafka / Kinesis) landing in the lake, often with Auto Loader or a streaming job |
| Long-tail sources with no connector | Same `Connector` interface | A custom connector, ideally inside the chosen library (e.g. a dlt source) so state and schema handling are shared |
| Repositories | One repo | Often separate repos for ingestion, dbt, orchestration and infrastructure; monorepos are also common |

Rule of thumb for a real team: **buy or reuse for standard sources, build only
for the long tail**, and decide on cost, data volume, freshness needs and how
much control over the raw data the team needs.

### When to split the repository
Split when one of these holds:
- different teams own the parts;
- the parts deploy on different schedules;
- their dependencies conflict.

Airflow and dbt often need incompatible library versions. That is why, in
phase 3, Airflow runs in its own Docker image.

Stay in one repo while one team owns everything and wants cross-layer changes
in a single pull request and a single CI run.

## Alternatives considered
- **dlt for the ads sources.** Closest to production, and still runs locally for
  free. Rejected for this project: the connector logic would become library
  calls, and the interview goal is to explain that logic line by line.
- **Separate repositories now.** That is more realistic. It would also add
  cross-repo versioning and CI for one person's portfolio. The import-free
  boundaries show the same design at a lower cost.

## Consequences
- The ingestion code has to be maintained like a tool, and it lacks features a
  real tool has:
  - schema-change handling;
  - a quarantine table for bad rows;
  - rate-limit backoff tuned per API;
  - connector updates when an API version changes.

  These are listed as shortcuts in `docs/WALKTHROUGH.md`.
- Moving to dlt or a managed tool would change only `ingestion/`:
  - the bronze table names and columns are the contract dbt reads;
  - the same names and columns must be kept, or a staging model must map them.
