# Running Flywheel Lab on Databricks (phase 8)

The same repository runs on a Databricks workspace. Why and how: ADR 0020. Code tour: `docs/WALKTHROUGH.md` section 9.

## 0. Once: log the CLI in to the workspace

```bash
make dbx-login
```

This prints the command below. Run it yourself. It opens the browser and saves the profile `flywheel-ws`. (The older profile `flywheel` points at the account console; the CLI will not overwrite it, so the workspace gets its own name.)

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile flywheel-ws
```

Check it with `databricks current-user me --profile flywheel-ws`. If a command says "account console host", the profile points at `accounts.cloud.databricks.com`. Log in again with the workspace host.

## 1. Everything, in order

Needs local data first: `make generate`, and `make dbt` for the parity check.

```bash
make dbx-all
```

| Step | Command | What it creates or does |
|---|---|---|
| 1 | `make dbx-setup` | SQL warehouse `flywheel-serverless` (2X-Small, auto-stop 10 min); catalog `flywheel`; schemas `raw`, `bronze`, `semantic`, `experiments`; Volume `/Volumes/flywheel/raw/landing` |
| 2 | `make dbx-ingest` | Parquet batches under `/Volumes/flywheel/raw/landing/_uploads/<table>/`, loaded into 11 tables `flywheel.bronze.*` |
| 3 | `make dbx-dbt` | `flywheel.staging.*`, `flywheel.intermediate.*`, `flywheel.marts.*`, `flywheel.reference.fx_rates`, plus every data test (P3 must WARN with 44) |
| 4 | `make dbx-metric-views` | 7 views `flywheel.semantic.mv_*` (`WITH METRICS LANGUAGE YAML`) |
| 5 | `make dbx-parity` | `docs/databricks_parity.md`: every benchmark query, DuckDB vs `MEASURE()`, rtol 1e-9 |

dbt asks for a browser login the first time (`auth_type: oauth`).

## 2. Try it

```bash
make dbx-metric M=roas START=2026-11-01 END=2026-11-30 DIM=platform
make dbx-ask Q="What was ROAS for Meta Ads in November 2026?"     # paid: Anthropic API
```

In the workspace's SQL editor:

```sql
SELECT platform, MEASURE(roas), MEASURE(cac_eur)
FROM flywheel.semantic.mv_acquisition
WHERE period_date BETWEEN '2026-11-01' AND '2026-11-30'
GROUP BY ALL;
```

The metric views also show up in Catalog Explorer, AI/BI dashboards and Genie, with the measure comments as documentation.

### 2b. The Genie agents (ADR 0021)

```bash
make dbx-genie        # create/update Flywheel Acquisition / Conversion / Retention / Experimentation
make dbx-genie-eval   # Genie's benchmark per agent + the RED refusals -> docs/genie_eval_results.md (~7 min)
```

Open an agent with the link the command prints, or go to **Genie** in the left menu. Each agent only sees its metric views. Asking the Retention agent about ROAS should get a "can't answer" reply.

**Slack** uses the official Databricks Genie app, so there is no code of ours. Setup ([docs](https://docs.databricks.com/aws/en/genie-one/genie-slack)):
1. The account admin enables Genie One (Settings → Feature enablement → Genie).
2. The workspace admin allows Slack in Settings → Security → External access. "Allow public messages" lets answers appear in channels.
3. The Slack admin installs the app with the install link from the docs.
4. Each person connects their own Databricks login, with the same email in both. Answers then use that person's Unity Catalog permissions.
5. `/databricks-genie config` chooses Genie One (routing to the agents) or one pinned agent.

The app answers in a DM, in a channel with `@Genie`, and in a group DM only if it was added when the group was created.

**Set up on this trial by the owner (2026-12-27).** In Slack, "Qual foi o ROAS por plataforma em novembro de 2026?" (asked in Portuguese) answered google_ads 3.43 and meta_ads 1.92, the same numbers as SQL and the Genie eval. It came from the first all-in-one space "Growth" (the answer cites it and has no "Confidence:" line), so the Slack app points at Growth, not yet at Genie One or the 4 domain agents.

## 3. The job (Asset Bundle)

```bash
make dbx-deploy   # databricks bundle validate + deploy
make dbx-job      # dbt_build (SQL warehouse) -> analyse_rank_v2 (serverless PySpark)
```

The job writes `flywheel.experiments.fct_experiment_results`. In development mode its name is prefixed with `[dev <you>]`, and it has no schedule, so it costs nothing until you run it.

## 4. Airflow on Databricks (optional)

1. In the account console, create a service principal and give it access to the catalog and the warehouse.
2. In `.env`, set:
   - `FLYWHEEL_DBT_TARGET=databricks_sp`;
   - `DATABRICKS_HOST`;
   - `DATABRICKS_HTTP_PATH` (from `uv run python -m dbx.env`);
   - `DATABRICKS_CLIENT_ID`;
   - `DATABRICKS_CLIENT_SECRET`.
3. Run `make airflow-up`.

The DAGs are the same. The pool becomes `default_pool`, and Delta maintenance is skipped, because predictive optimization handles it.

## 5. Cleaning up

Stop the warehouse in the UI, or wait for its 10-minute auto-stop. To remove everything, run `DROP CATALOG flywheel CASCADE` in the SQL editor. That cannot be undone, so run it yourself.

## Results of the first run (2026-12-26)

| Step | Result |
|---|---|
| `dbx-setup` | warehouse, catalog, 4 schemas, Volume |
| `dbx-ingest` | 11 tables in 57.2 s; counts identical to local |
| `dbx-dbt` | PASS=133 WARN=1 (P3: 44) ERROR=0, 58.5 s |
| `dbx-metric-views` | 7 views |
| `dbx-parity` | 33 queries, 0 differences (rtol 1e-9), 24 s |
| `dbx-deploy` + `dbx-job` | job green in 2 min 25 s; same experiment verdicts as local |

## What does not run on this workspace
The workspace is serverless only.
- **M6 (Spark debugger):** serverless exposes no Spark event logs.
- **The P2 bad join:** it needs broadcast and AQE turned off, which serverless does not allow.

Both stay local (`make eval-debugger`). The ADR explains what a classic cluster would need.
