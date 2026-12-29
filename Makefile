# Flywheel Lab. Every target prints what it does. `make help` lists them.

.DEFAULT_GOAL := help
UV ?= uv
# Absolute data folder, shared by ingestion, dbt (profiles.yml) and later Airflow.
export FLYWHEEL_DATA_DIR := $(CURDIR)/data
# Airflow (phase 3): the repo is mounted in the containers at this same path (ADR 0011).
export FLYWHEEL_HOME := $(CURDIR)
export AIRFLOW_UID := $(shell id -u)
COMPOSE := docker compose
DBT := cd dbt && DBT_PROFILES_DIR=. $(UV) run dbt

.PHONY: help setup generate test lint format ci clean manifest airflow-build airflow-up airflow-down \
        airflow-test airflow-backfill airflow-status \
        ingest ads-api dbt dbt-dev dbt-dev-defer dbt-docs-draft warehouse-ui sql dbt-cli airflow-up airflow-down demo-late-data experiment experiment-validate spark-jobs ask metric benchmark debug-spark eval-debugger \
        dbx-login dbx-setup dbx-ingest dbx-dbt dbx-metric-views dbx-metric dbx-parity dbx-ask \
        dbx-deploy dbx-job dbx-all dbx-genie dbx-genie-eval

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

setup: ## Install Python 3.11 and all dependencies with uv
	@echo ">> Installing Python 3.11 and dependencies (uv sync)"
	$(UV) python install 3.11
	$(UV) sync

generate: ## Generate ~90 days of synthetic data into data/landing and data/mock_ads_api
	@echo ">> Generating synthetic data (generator/config.yaml, fixed seed)"
	$(UV) run python -m generator

test: ## Run all tests (pytest)
	@echo ">> Running pytest"
	$(UV) run pytest

lint: ## Check code style (ruff lint + format check)
	@echo ">> Running ruff"
	$(UV) run ruff check .
	$(UV) run ruff format --check .

format: ## Auto-format code with ruff
	@echo ">> Formatting with ruff"
	$(UV) run ruff check --fix .
	$(UV) run ruff format .

ci: ## What GitHub Actions runs: lint, generate, ingest, dbt (sampled ci target + full), tests, statsmodels validation, debugger eval
	@echo ">> CI pipeline (also .github/workflows/ci.yml)"
	$(MAKE) lint
	$(MAKE) generate
	$(MAKE) ingest
	@echo ">> dbt build --target ci (10% visitor sample, data/warehouse_ci.duckdb): the dbt check"
	mkdir -p data/lake/marts_ci
	$(DBT) build --target ci
	@echo ">> dbt build --target prod (full data, ~20 s): Spark skew and the semantic tests need full volumes"
	$(MAKE) dbt
	$(UV) run pytest
	$(UV) run python -m semantic.evaluate --offline
	$(UV) run python -m experimentation.validate
	$(UV) run python -m agents.spark_debugger.eval_debugger

clean: ## Delete generated data, logs and dbt artifacts
	@echo ">> Removing data/, logs/, dbt/target, dbt/state"
	rm -rf data logs dbt/target dbt/state dbt/logs

ingest: ## Load landing + mock Ads API into Delta bronze (resumes from data/state). Optional: SOURCE=, START=, END=
	@echo ">> Ingesting $(or $(SOURCE),all sources) into data/lake/bronze (Delta, delta-rs)"
	$(UV) run python -m ingestion $(if $(SOURCE),--source $(SOURCE)) $(if $(START),--start $(START)) $(if $(END),--end $(END))

ads-api: ## Serve the mock Ads API on http://localhost:8008 (optional; ingest runs it in-process)
	@echo ">> Serving the mock Ads API on :8008 (set MOCK_ADS_API_URL=http://localhost:8008 to use it)"
	$(UV) run uvicorn ingestion.mock_ads_api.app:app --factory --port 8008

dbt: ## Build dbt on full data (prod target): seeds, models, tests; save prod manifest
	@echo ">> dbt build --target prod (full data, data/warehouse.duckdb)"
	mkdir -p data/lake/marts
	$(DBT) build --target prod
	@echo ">> Saving prod manifest to dbt/state/prod/ (used by --defer)"
	mkdir -p dbt/state/prod && cp dbt/target/manifest.json dbt/state/prod/manifest.json

dbt-dev: ## Build dbt on a 10% visitor sample (dev target, data/warehouse_dev.duckdb)
	@echo ">> dbt build --target dev (sampled by hash(visitor_id))"
	mkdir -p data/lake/marts_dev
	$(DBT) build --target dev

dbt-dev-defer: ## Build only models changed vs prod; read unchanged parents from prod (--defer)
	@echo ">> dbt build state:modified+ --defer against dbt/state/prod (run 'make dbt' first)"
	mkdir -p data/lake/marts_dev_defer
	$(DBT) build --target dev_defer --select state:modified+ --defer --favor-state --state state/prod

# START/END (optional) set the incremental window vars, e.g. START=2026-11-20 END=2026-11-20.
# ($(comma) because a literal comma would end the $(if ...) argument.)
comma := ,
DBT_WINDOW = $(if $(START),--vars '{start_date: "$(START)"$(comma) end_date: "$(or $(END),$(START))"}')
dbt-cli: ## Any dbt command on prod: make dbt-cli ARGS="build --select fct_bookings" [START= END=]
	@echo ">> cd dbt && dbt $$ARGS --target prod $(if $(START),(window $(START) .. $(or $(END),$(START))))"
	$(DBT) $$ARGS --target prod $(DBT_WINDOW)

dbt-docs-draft: ## Draft missing column descriptions with the LLM into a review file (needs ANTHROPIC_API_KEY)
	@echo ">> Drafting missing dbt column descriptions into dbt/column_docs_review.yml (never edits models)"
	$(UV) run python scripts/draft_column_docs.py

warehouse-ui: ## Browse the dbt warehouse (read-only) in Harlequin, a terminal SQL IDE; Ctrl+Q quits
	@echo ">> Opening data/warehouse.duckdb read-only in Harlequin (stop it before 'make dbt': one writer per file)"
	@test -f data/warehouse.duckdb || (echo "data/warehouse.duckdb not found: run 'make dbt' first" && exit 1)
	$(UV) run harlequin --adapter duckdb --init-path scripts/warehouse_ui_init.sql

sql: ## Run one read-only query on the warehouse: make sql Q="select ..."
	@echo ">> Read-only query on data/warehouse.duckdb"
	@$(UV) run python scripts/sql.py "$$Q"

# --- phase 3: Airflow ------------------------------------------------------------------
manifest: ## Rewrite airflow/include/manifest/manifest_simplified.json from dbt (after make dbt)
	@echo ">> Writing the simplified dbt manifest Airflow reads"
	$(UV) run python scripts/simplify_manifest.py

airflow/.env:
	@echo ">> Writing airflow/.env: random local Fernet key and JWT secret (git-ignored)"
	@printf 'AIRFLOW__CORE__FERNET_KEY=%s\nAIRFLOW__API_AUTH__JWT_SECRET=%s\n' \
		"$$(python3 -c 'import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())')" \
		"$$(python3 -c 'import secrets;print(secrets.token_hex(32))')" > $@

airflow-build: airflow/.env ## Build the Airflow image (Airflow 3.3.2 + Cosmos + the project's uv.lock pins)
	@echo ">> Exporting uv.lock pins for the image, then docker compose build"
	$(UV) export --frozen --no-dev --no-hashes --no-emit-project --quiet -o airflow/requirements-project.txt
	$(COMPOSE) build

airflow-up: airflow/.env ## Start Airflow (UI http://localhost:8080); needs make generate, ingest, dbt first
	@echo ">> Starting Airflow with Docker Compose (Postgres, scheduler, dag-processor, api-server)"
	@test -f data/warehouse.duckdb || (echo "Run 'make generate ingest dbt' first" && exit 1)
	@test -f airflow/requirements-project.txt || $(MAKE) airflow-build
	$(UV) run python scripts/simplify_manifest.py --check
	$(COMPOSE) up -d --wait
	@echo ">> Airflow is up: http://localhost:8080 (no login). DAGs start paused."

airflow-down: ## Stop Airflow (keeps its metadata DB)
	@echo ">> Stopping Airflow"
	$(COMPOSE) down

airflow-test: airflow/.env ## Run the DAG integrity tests inside the Airflow image
	@echo ">> pytest airflow/tests inside the Airflow container"
	$(COMPOSE) run --rm -w $(CURDIR) airflow-cli bash -c "python -m pytest airflow/tests -q -p no:cacheprovider"

airflow-backfill: ## Backfill every DAG for 7 days (START=2026-11-13 END=2026-11-19 by default)
	@echo ">> Backfilling every DAG for $(or $(START),2026-11-13) .. $(or $(END),2026-11-19)"
	$(UV) run python scripts/airflow_ops.py backfill --start $(or $(START),2026-11-13) --end $(or $(END),2026-11-19)

airflow-status: ## Show the latest runs of every Flywheel DAG
	@$(UV) run python scripts/airflow_ops.py status

demo-late-data: ## Simulate P4: 2026-11-20 product files land late; sensors wait, the SLO alert fires
	@echo ">> P4 demo: holding back 2026-11-20 product files, then letting them land"
	$(UV) run python scripts/airflow_ops.py demo-late-data

# --- later phases ---------------------------------------------------------------------
experiment: ## Analyse rank_v2 in PySpark (naive vs clustered SEs) -> Delta results + docs/experiment_report.md
	@echo ">> PySpark: rank_v2 effects with naive and visitor-clustered SEs (reads data/lake/marts/)"
	$(UV) run python -m experimentation.run

experiment-validate: ## Compare the PySpark estimator with statsmodels on a sample (1e-6)
	@echo ">> Validating PySpark clustered SEs against statsmodels"
	$(UV) run python -m experimentation.validate

spark-jobs: ## Run the P2 bad and fixed join jobs (event logs in data/spark-events/)
	@echo ">> bad_join_job (skewed sort-merge join) then fixed_join_job (pre-aggregate + broadcast)"
	$(UV) run python -m experimentation.jobs.bad_join_job
	$(UV) run python -m experimentation.jobs.fixed_join_job
ask: ## Ask in natural language: make ask Q="What was ROAS for Meta Ads last month?" (needs ANTHROPIC_API_KEY)
	@echo ">> Router -> domain agent -> certified metrics (semantic/). Question: $(Q)"
	@test -n "$(Q)" || (echo 'Usage: make ask Q="your question"' && exit 1)
	$(UV) run $(if $(wildcard .env),--env-file .env) python -m semantic.ask "$(Q)"

metric: ## Query a certified metric without the LLM: make metric M=roas START=2026-11-01 END=2026-11-30 DIM=platform
	@echo ">> query_builder: $(M) $(START)..$(END) $(if $(DIM),by $(DIM))"
	$(UV) run python -m semantic.ask --query $(M) $(if $(START),--start $(START)) $(if $(END),--end $(END)) $(if $(DIM),--dimension $(DIM))

benchmark: ## M5 benchmark: deterministic checks always; the 40 agent questions only if ANTHROPIC_API_KEY is set
	@echo ">> semantic/benchmark.yaml -> docs/benchmark_results.md"
	$(UV) run $(if $(wildcard .env),--env-file .env) python -m semantic.evaluate
debug-spark: ## Profile + pre-diagnose a Spark event log: make debug-spark LOG=bad_skewed_join (app name or path)
	@echo ">> Spark debugger: profile and rule-based diagnosis of $(LOG) (then use the spark-debugger skill)"
	@test -n "$(LOG)" || (echo 'Usage: make debug-spark LOG=<event log path or app name>' && exit 1)
	$(UV) run python -m agents.spark_debugger.diagnose $(LOG)

eval-debugger: ## Run the 4 bad Spark jobs and check the profiler identifies each root cause
	@echo ">> Running 4 deliberately broken Spark jobs, then profiling their event logs"
	$(UV) run python -m agents.spark_debugger.eval_debugger

# --- Phase 8: Databricks (ADR 0020). Same code, FLYWHEEL_ENGINE=databricks. ------------------
# Auth: the Databricks CLI profile below (`make dbx-login` prints the command). No tokens here.
DBX_PROFILE ?= flywheel-ws
# Override with your workspace: make dbx-login DBX_HOST=https://...
DBX_HOST ?= https://<your-workspace>.cloud.databricks.com
DBX := FLYWHEEL_ENGINE=databricks DATABRICKS_CONFIG_PROFILE=$(DBX_PROFILE)

dbx-login: ## Print the one command that logs the CLI in to the workspace (you run it)
	@echo ">> Run this yourself (opens the browser, saves profile '$(DBX_PROFILE)'):"
	@echo "   databricks auth login --host $(DBX_HOST) --profile $(DBX_PROFILE)"

dbx-setup: ## Databricks: SQL warehouse, catalog flywheel, schemas, landing Volume (idempotent)
	@echo ">> Creating Databricks resources (dbx/setup.py)"
	$(DBX) $(UV) run python -m dbx.setup

dbx-ingest: ## Databricks: same connectors -> Volume -> flywheel.bronze.* (state: data/state_databricks). SOURCE= START= END=
	@echo ">> Ingesting into Unity Catalog bronze (INSERT ... REPLACE WHERE)"
	$(DBX) $(UV) run python -m ingestion --source $(or $(SOURCE),all) $(if $(START),--start $(START)) $(if $(END),--end $(END))

dbx-dbt: ## Databricks: dbt build on the SQL warehouse (target databricks, full data; unit tests are DuckDB-only)
	@echo ">> dbt build --target databricks (catalog flywheel; artifacts in dbt/target_databricks)"
	eval "$$($(DBX) $(UV) run python -m dbx.env)" && cd dbt && DBT_PROFILES_DIR=. $(UV) run dbt build \
		--target databricks --target-path target_databricks --exclude-resource-type unit_test

dbx-metric-views: ## Databricks: create the Unity Catalog metric views (semantic/databricks/metric_views/)
	@echo ">> CREATE OR REPLACE VIEW flywheel.semantic.mv_* WITH METRICS LANGUAGE YAML"
	$(DBX) $(UV) run python -m semantic.databricks.deploy

dbx-metric: ## Databricks: one certified metric via MEASURE(): make dbx-metric M=roas START= END= DIM=
	@echo ">> metric view query: $(M) $(START)..$(END) $(if $(DIM),by $(DIM))"
	$(DBX) $(UV) run python -m semantic.ask --query $(M) $(if $(START),--start $(START)) $(if $(END),--end $(END)) $(if $(DIM),--dimension $(DIM))

dbx-parity: ## Databricks: every benchmark query on DuckDB vs the metric views -> docs/databricks_parity.md
	@echo ">> Parity: query_builder (DuckDB) vs MEASURE() (Databricks), rtol 1e-9"
	DATABRICKS_CONFIG_PROFILE=$(DBX_PROFILE) $(UV) run python -m semantic.databricks.parity

dbx-ask: ## Databricks: the agents answer from the metric views (needs an Anthropic key or ant login; paid)
	@echo ">> Router -> domain agent -> metric views. Question: $(Q)"
	@test -n "$(Q)" || (echo 'Usage: make dbx-ask Q="your question"' && exit 1)
	$(DBX) $(UV) run $(if $(wildcard .env),--env-file .env) python -m semantic.ask "$(Q)"

dbx-deploy: ## Databricks: validate + deploy the Asset Bundle (databricks.yml)
	@echo ">> databricks bundle validate + deploy (profile $(DBX_PROFILE))"
	databricks bundle validate --profile $(DBX_PROFILE)
	databricks bundle deploy --profile $(DBX_PROFILE)

dbx-job: ## Databricks: run the bundle job (dbt build -> rank_v2 analysis on serverless)
	@echo ">> databricks bundle run growth_daily_databricks"
	databricks bundle run growth_daily_databricks --profile $(DBX_PROFILE)

dbx-genie: ## Databricks: create/update the 4 domain Genie agents over the metric views
	@echo ">> Genie agents acquisition / conversion / retention / experimentation (semantic/databricks/genie.py)"
	$(DBX) $(UV) run python -m semantic.databricks.genie

dbx-genie-eval: ## Databricks: run each Genie agent's benchmark + the refusal checks (go-live bar 90%)
	@echo ">> Genie benchmarks -> docs/genie_eval_results.md (semantic/databricks/genie_eval.py)"
	$(DBX) $(UV) run python -m semantic.databricks.genie_eval

dbx-all: dbx-setup dbx-ingest dbx-dbt dbx-metric-views dbx-parity ## Databricks: empty workspace -> parity report
	@echo ">> Databricks pipeline done. Next: make dbx-deploy dbx-job (experiment on serverless)"
