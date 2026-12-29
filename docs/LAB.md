# Hands-on lab (20 minutes)

Five short exercises. In each one you **run something, look at the result, and
break or prove one idea**. Every "you should see" number below came from running
these exact commands on the default data (seed 42).

Run everything from the repo root. Each exercise has a question; try to answer
it before opening the hidden answer.

**Before you start (only if `data/` is empty or you changed things):**
```bash
make clean && make generate && make ingest && make dbt     # ~30 s, back to a known state
```

Two helpers used below:
- `make sql Q="..."` runs one read-only query. It sees the dbt warehouse
  (`staging.*`, `marts.*`, ...) and the bronze Delta tables as `bronze.<table>`.
- `make dbt-cli ARGS="..."` runs any dbt command on the prod target.
  It prints the real command, so you can see what it runs.

> DuckDB allows one writer per file. If `make warehouse-ui` is open, quit it
> (Ctrl+Q) before exercises 2 and 5, which run dbt.

---

## 1. P5: USD hiding in a column called `gmv_eur` (3 min)

Bronze keeps the source exactly as it arrived. Compare the same bookings in bronze and in the mart:

```bash
make sql Q="select b.booking_id, b.currency, b.gmv_eur as bronze_gmv_eur, f.fx_rate_to_eur, f.gmv_eur as mart_gmv_eur from bronze.product_bookings b join marts.fct_bookings f using (booking_id) where b.currency = 'USD' order by booking_id limit 3"
```
You should see:
```
│ bk_0009103 │ USD │ 38.08 │ 0.891775 │ 33.96 │
│ bk_0009106 │ USD │  78.7 │ 0.891775 │ 70.18 │
```
Now the whole mixed-currency week (2026-10-19 .. 10-25):
```bash
make sql Q="select b.currency, count(*) n, round(sum(b.gmv_eur),2) bronze_sum, round(sum(f.gmv_eur),2) mart_sum from bronze.product_bookings b join marts.fct_bookings f using (booking_id) where b.event_date between '2026-10-19' and '2026-10-25' group by 1 order by 1"
```
You should see EUR rows unchanged (127,044.94 in both), and USD at **76,367.94 in bronze vs 67,995.02 in the mart**.

**Question:** what would a dashboard reading bronze directly report for that week, and why didn't we fix the currency in bronze?

<details><summary>Answer</summary>

It would overstate GMV by about 8,373 EUR: 567 USD bookings summed as if they
were euros. Bronze is a faithful copy of the source, so if the conversion logic
changes, we can re-run dbt without re-ingesting. The fix lives in one place,
`stg_product__bookings.sql`, using the `fx_rates` seed. The mart keeps
`original_currency` and `fx_rate_to_eur`, so every EUR value can be traced back.
</details>

---

## 2. P3: a data test that warns, and how to make it fail (4 min)

Find the orphan ad spend:
```bash
make sql Q="select campaign_id, platform, count(*) as days, round(sum(spend_eur),2) as spend_eur from marts.fct_ad_spend_daily where not is_known_campaign group by all order by 1"
```
You should see `gads_1999` (22 days, 561.96) and `meta_2999` (22 days, 1,396.82).
These campaigns are not in `dim_campaigns`.

Run the mart's tests, then run them again treating warnings as errors:
```bash
make dbt-cli ARGS="test --select fct_ad_spend_daily"
make dbt-cli ARGS="--warn-error test --select fct_ad_spend_daily"
```
The first run ends with `WARN 44 relationships_...` and `PASS=5 WARN=1 ERROR=0`, exit code 0.
The second ends with `PASS=5 WARN=0 ERROR=1` and `make: *** Error 2`.

Open `dbt/models/marts/acquisition/_acquisition__marts.yml` and find `warn_if: ">0"` / `error_if: ">100"`.

**Question:** why keep the orphan rows and only warn, instead of filtering them out or failing the build?

<details><summary>Answer</summary>

The money was really spent: dropping it would understate CAC. So the rows stay,
flagged by `is_known_campaign`. A few orphans are normal, since campaigns get
deleted in the ad platform, so the build keeps running and someone gets warned.
More than 100 orphan rows suggests a broken campaign sync, so the build stops.
`--warn-error` is how CI can be stricter than the daily run (ADR 0008).
</details>

---

## 3. Re-run a day: idempotency and the Delta log (5 min)

Look at three days in bronze, and at the Delta log:
```bash
make sql Q="select event_date, count(*) as row_count, count(distinct _batch_id) as batches, min(_loaded_at) as loaded_at from bronze.product_bookings where event_date between '2026-11-19' and '2026-11-21' group by 1 order by 1"
ls data/lake/bronze/product_bookings/_delta_log
```
You should see 261 / 214 / 382 rows, all loaded at the same time, and one log file (`...000.json`).

Re-load 2026-11-20 **twice**, then repeat both commands:
```bash
make ingest SOURCE=product_bookings START=2026-11-20
make ingest SOURCE=product_bookings START=2026-11-20
```
You should see:
- still 261 / 214 / 382 rows;
- only 2026-11-20 has a new `loaded_at`;
- the log now has `...000`, `...001` and `...002.json`.

Open `...001.json`. You will find `"predicate":"event_date = '2026-11-20'::date"`,
`"num_removed_files":1` and `"num_added_files":1`.

Now look at the day's folder, and count it two ways (`bronze.product_bookings` is a view over `delta_scan(...)`, which reads the Delta log):
```bash
ls data/lake/bronze/product_bookings/event_date=2026-11-20
make sql Q="select count(*) as rows_if_read_as_plain_parquet from read_parquet('data/lake/bronze/product_bookings/event_date=2026-11-20/*.parquet')"
make sql Q="select count(*) as rows_via_delta_log from bronze.product_bookings where event_date = '2026-11-20'"
```
You should see 3 Parquet files, **642** rows read as plain Parquet, and **214** rows through Delta.

**Question:** where did the 642 come from, and why is 214 right?

<details><summary>Answer</summary>

Each load wrote a new file, and the old ones stay on disk: 3 loads × 214 = 642.
The Delta log marks the old files as removed, so a Delta reader sees only the
newest one. The table is what the log says, not what the folder holds. This is
why a re-run never duplicates data. `vacuum()` deletes the dead files later; that
is the Delta maintenance task in phase 3.
</details>

---

## 4. P4: the file that hasn't landed yet (3 min)

Pretend 2026-11-20's bookings file is late: move it away, try to load, then put it back.
```bash
mv data/landing/bookings/date=2026-11-20 data/landing/_late_bookings
make ingest SOURCE=product_bookings START=2026-11-20
ls data/lake/bronze/product_bookings/_delta_log
mv data/landing/_late_bookings data/landing/bookings/date=2026-11-20
```
You should see:
- the load fails with `MissingLandingFile: .../date=2026-11-20/part-0.parquet has not landed yet` and `make: *** [ingest] Error 1`;
- no new log file appears.

**Question:** loading an empty day would be easier. Why fail instead?

<details><summary>Answer</summary>

An empty day would look like "no bookings on 2026-11-20". dbt would build,
revenue for that day would be zero, and nobody would notice. Failing keeps the
day missing and makes the problem visible. In phase 3 an Airflow sensor waits
for the file, and an SLO alert fires if the file is still late. When the file
arrives at 11:00, re-running the day is safe because of exercise 3.
</details>

---

## 5. A dbt incremental run for one day (4 min)

Count the mart, rebuild only 2026-11-20, count again:
```bash
make sql Q="select count(*) as total_rows, count(*) filter (where booking_date = '2026-11-20') as rows_2026_11_20, count(*) - count(distinct booking_id) as duplicates from marts.fct_bookings"
make dbt-cli ARGS="run --select fct_bookings" START=2026-11-20
make sql Q="select count(*) as total_rows, count(*) filter (where booking_date = '2026-11-20') as rows_2026_11_20, count(*) - count(distinct booking_id) as duplicates from marts.fct_bookings"
```
You should see `19280 | 214 | 0` before and after, and dbt printing
`OK created sql incremental model marts.fct_bookings [OK 214 ...]`. The printed
command shows the `--vars '{start_date: ..., end_date: ...}'` it passed.

Open `dbt/macros/incremental_window.sql` and the config block at the top of
`dbt/models/marts/conversion/fct_bookings.sql` (`delete+insert`, `unique_key`).

**Question:** this is the same idea as exercise 3, one layer up. What is it, and who will pass `START` in phase 3?

<details><summary>Answer</summary>

Replace a window instead of appending to it. dbt deletes the rows whose
`booking_id` is in the new batch, then inserts the batch, so running the same day
again changes nothing. Without dates, the window is the last 3 days
(`lookback_days`) to catch late data. In phase 3, Airflow passes its data
interval as `start_date` / `end_date`, so a backfill or a late-file re-run
rebuilds exactly those days, in bronze and in dbt.
</details>

---

## What you just proved, in one breath
Bronze is a faithful, idempotent copy (1, 3). Problems are caught by tests with
deliberate severity (2) and by refusing partial data (4). Every layer can
re-run any window safely (3, 5). That safety is what makes the phase 3
orchestration simple.

Want more? `make warehouse-ui` to browse every table; `make dbt-dev-defer` after
editing a model to rebuild only what changed (see WALKTHROUGH section 3).

---

# Phase 3: Airflow (about 20 minutes)

Start Airflow first (`make airflow-up`, the first build takes a few minutes) and keep
the laptop lid open: a sleeping laptop stops Docker and fails running tasks.
The UI is http://localhost:8080 (local only, no login).

## 6. Find a sensor nobody wrote (3 min)

In the UI, open `growth_acquisition_transformations` → **Graph**. You will see
`wait_for_fct_bookings_model_build` and `wait_for_fx_rates_seed_build` in front of
the models that need them. Now look at where that comes from:
```bash
grep -A12 '"model.flywheel.fct_attribution_last_touch": {' airflow/include/manifest/manifest_simplified.json
```
You should see the tag `dag_id:growth_acquisition_transformations` and, under
`depends_on`, `model.flywheel.fct_bookings`: a model tagged for the **conversion** DAG.

**Question:** what happens if you add a new `ref('fct_bookings')` in another domain?

<details><summary>Answer</summary>

After `make dbt` and `make manifest`, DbtDagExtended sees that the new model depends on
a model owned by another DAG and adds a sensor on `fct_bookings_model_build`. Nobody
edits Airflow code. `make airflow-test` fails if a cross-DAG ref has no sensor, or if
the checked-in manifest is stale.
</details>

## 7. Every bronze row knows which Airflow run loaded it (2 min)

```bash
make sql Q="select event_date, count(*) as row_count, any_value(_batch_id) as batch_id from bronze.product_bookings where event_date between '2026-11-13' and '2026-11-15' group by 1 order by 1"
```
After `make airflow-backfill` you should see:
```
│ 2026-11-13 │ 261 │ backfill__2026-11-14T03:00:00+00:00 │
│ 2026-11-14 │ 279 │ backfill__2026-11-15T03:00:00+00:00 │
│ 2026-11-15 │ 189 │ backfill__2026-11-16T03:00:00+00:00 │
```

**Question:** why does the data of 2026-11-13 carry a run id that says 2026-11-14?

<details><summary>Answer</summary>

The run for business day D covers [D 03:00, D+1 03:00) and executes at D+1 03:00.
Airflow 3 names a run after when it runs. Inside the tasks, `{{ ds }}` is D, the day
loaded. `_batch_id` lets you go from any bronze row to the exact Airflow run and its logs.
</details>

## 8. A warning that reaches a person (2 min)

```bash
grep dbt_test_warn logs/alerts.jsonl | head -1
```
You should see one JSON line with `"kind": "dbt_test_warn"`,
`"dag_id": "growth_acquisition_transformations"` and a message
`dbt WARN: test.flywheel.relationships_fct_ad_spend_daily_campaign_id__... (44 rows)`:
P3, the orphan campaigns from exercise 2.

**Question:** the dbt task that ran this test succeeded. How did the warning get out?

<details><summary>Answer</summary>

A WARN never fails a task. A Cosmos callback copies each task's `run_results.json` to
`logs/dbt_runs/`, and `report_dbt_results`, at the end of the DAG, reads every file and
sends WARN, FAIL and ERROR results to `logs/alerts.jsonl` (and to Slack if
`SLACK_WEBHOOK_URL` is set). The test has two parents, so it runs twice; the report
sends one alert per test.
</details>

## 9. P4 live: the files are late (6 min)

```bash
make demo-late-data
```
The script:
1. moves 2026-11-20's product files away ("not landed yet");
2. starts that day's conversion runs with a 2-minute SLO;
3. shows the sensors waiting;
4. puts the files back ("they land, late");
5. waits for both runs and prints the alerts.

During step 3, open `growth_conversion_ingestion` in the UI: the
`wait_for_landing_*` sensors are **up_for_reschedule** (yellow), not running.
`growth_conversion_transformations` waits on `wait_for_publish_*`.

**Question:** what did not happen during the wait, and why does that matter?

<details><summary>Answer</summary>

Nothing loaded an empty day. No dbt model ran on partial data. No worker slot was held
for minutes (reschedule mode frees it between checks). When the files landed, the runs
continued by themselves. They finished after their deadline, so `check_slo` sent a
`slo_miss` alert. Re-running the day later is safe because loads replace the day
(exercise 3).
</details>

## 10. Re-run one model for one day (4 min)

In the UI, open `growth_conversion_transformations` → the run for **2026-11-15** →
task `fct_bookings_model_build` → **Clear** (only this task, not downstream).
When it is green again:
```bash
make sql Q="select count(*) as total_rows, count(*) filter (where booking_date = '2026-11-15') as rows_2026_11_15, count(*) - count(distinct booking_id) as duplicates from marts.fct_bookings"
```
You should see `19280 | 189 | 0`, before and after.

**Question:** what did the task actually run?

<details><summary>Answer</summary>

`dbt build --select fqn:flywheel.marts.conversion.fct_bookings --vars {start_date:
'2026-11-15', end_date: '2026-11-15'}`. Open the task log to see that command.
It is exercise 5 again, with Airflow choosing the day: delete+insert of that
day's bookings, then the model's tests.
</details>

## What phase 3 adds, in one breath
Airflow decides when and in which order everything runs. The wiring comes from the dbt
graph (6), each row is traceable to a run (7), warnings reach a person (8), late data
waits instead of breaking things (9), and any model can be re-run for any day (10).

---

# Phases 4–6: experiment, semantic layer, Spark debugger (15 min)

## 11. P1: the same effect, two verdicts (4 min)

```bash
make experiment
```
You should see:
```
ndcg_at_10   effect +0.00679  p naive 1.3e-33  p clustered 0.13  -> not enough evidence (naive would say: ship)
...
revenue_eur  effect +0.44283  p naive 0.51  p clustered 0.51  -> not enough evidence ...
```

**Question:** the effect is identical in both analyses. What changed, and why does revenue show no difference between naive and clustered?

<details><summary>Answer</summary>

Only the standard error changed, and it is 8× larger when clustered. NDCG has one row per search request, while visitors are randomized. A few visitors make hundreds of near-identical searches, so naive OLS counts far too many independent observations. Revenue has one row per visitor (the randomization unit): clusters of size 1, so the two SEs coincide (1.0× in `docs/experiment_report.md`).
</details>

## 12. A certified metric is a reviewed formula (4 min)

```bash
make metric M=roas START=2026-11-01 END=2026-11-30
```
You should see `value 2.6793…` (numerator 85,224.23, denominator 31,808.05). Now compute ROAS as an average of daily ROAS:
```bash
make sql Q="select avg(r) from (select a.d, sum(a.rev) / any_value(b.s) as r from (select booking_date d, net_revenue_eur rev from marts.fct_attribution_last_touch where is_attributed and booking_date between '2026-11-01' and '2026-11-30') a join (select spend_date d, sum(spend_eur) s from marts.fct_ad_spend_daily group by 1) b using (d) group by 1)"
```
You should see `2.6905…`. Then try:
```bash
make metric M=roas DIM=destination
```
You should see: `QueryError: roas cannot be sliced by 'destination'; allowed: ['platform']`.

**Question:** which ROAS is right, and why does the refusal matter for an LLM agent?

<details><summary>Answer</summary>

Sum over sum (2.679) is the definition in `semantic/metrics.yml` (a ratio metric). An average of daily ratios gives small-spend days the same weight as big ones. Two plausible SQL queries give two different numbers; a certified metric removes that choice. The refusal shows that the agent cannot invent a slice the metric does not support. The query builder fails loudly instead of returning a number for a meaningless question.
</details>

## 13. The tests that make the agent trustworthy without an API key (3 min)

```bash
uv run pytest semantic -q
uv run python -m semantic.evaluate --offline
```
You should see `21 passed` and `Deterministic: 40 items, 0 problems`.

**Question:** how does `test_agent_number_not_in_any_query_result_is_withheld` work without a model?

<details><summary>Answer</summary>

A `ScriptedClient` plays the model's turns: it routes, calls `query_metric`, then submits ROAS = 9.99, a number no query returned. `ask()` checks every submitted value against the cited query's rows (`ToolSession.value_is_backed`). The value is withheld and the answer becomes RED. The test exercises the real loop, tools and tier rule; only the model is replaced.
</details>

## 14. Find the skew from the event log (4 min)

```bash
make debug-spark LOG=bad_skewed_join
```
You should see `"cause": "skewed_join"`, a call site `write request supply at skewed_join.py:23`, and a p95/median ratio far above 5 (46 in our run).

**Question:** the call site points to a `write`. Is the write the problem?

<details><summary>Answer</summary>

No. Spark is lazy: the write is the action that runs the whole plan. The evidence (`SortMergeJoin`, broadcast disabled, one task many times the median) points back to `requests.join(activities, "destination")`, a many-to-many join on a key where Rome has ~48% of the rows. The fix is in `experimentation/jobs/fixed_join_job.py`: pre-aggregate activities per destination, then broadcast.
</details>
