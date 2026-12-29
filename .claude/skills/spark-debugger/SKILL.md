---
name: spark-debugger
description: Diagnose a slow or failing PySpark job from its Spark event log and source file. Use when asked why a Spark job is slow, to debug a Spark stage, skew, spill, shuffle or partitions, or to review a job in data/spark-events/ or agents/spark_debugger/bad_jobs/.
---

# Spark debugger

Input: an event log (a path, or an app name in `data/spark-events/`) and the job's source file.
Output: **diagnosis, evidence, a fix as a diff, and the expected effect.** The evidence must use numbers from the profile, never guesses.

## 1. Profile the run (always first)

```bash
uv run python -m agents.spark_debugger.diagnose <event log or app name>
```

This prints:
- the rule-based pre-diagnosis (`cause`, `category`, `stage_id`, `call_site`, `evidence`, `fix_hint`);
- the 3 slowest stages, the Spark config and the total cores.

For every per-stage number, run `uv run python -m agents.spark_debugger.profile_eventlog <log>`.
The thresholds are in `agents/spark_debugger/thresholds.yml`. Quote them when you use one.

## 2. Follow the decision tree, in this order, and stop at the first clear root cause

Fix the cheapest layer first. A config problem makes every execution metric look worse, so check the layers from the top.

1. **Infrastructure / configuration**
   - Executors and cores: `total_cores`, `config.master`.
   - Partitions: a stage that reads shuffle data with `n_tasks` below `total_cores` leaves cores idle. Check `config.shuffle_partitions` and whether AQE is on.
   - Memory: `driver_memory`, `executor_memory`, `memory_fraction`. Only blame memory when spill or GC confirms it (step 2).
2. **Spark execution**, slowest stage first
   - Skew: `task_p95_over_median` or `task_max_over_median` above 5. One task does most of the work. Look at the join and aggregation keys (`sql_plan_operators`: `SortMergeJoin` means a shuffle join).
   - Shuffle: large `shuffle_read_bytes` or `fetch_wait_ms` compared with the input.
   - Spill: `spill_bytes` above 10 MB. Execution memory is too small for the sort or aggregation.
   - GC: `gc_share` above 0.2.
3. **Code**
   - A Python UDF (`BatchEvalPython` / `ArrowEvalPython` in the plan) where a built-in exists.
   - Joins that multiply rows: a many-to-many on a skewed key, or a cartesian product.
   - `collect()` / `toPandas()` on large data.

If the pre-diagnosis says `none`, still check the slowest stage by hand: the rules can miss things. Say which rule came closest.

## 3. Map the slow stage to source lines

`call_site` looks like `write request supply at skewed_join.py:23`. Jobs label their actions with `experimentation.spark.spark_step`, which records the Python file and line of the action.
- Open that file at that line.
- Spark is lazy: the slow work is in the transformations that build the DataFrame used there (joins, groupBy, UDFs), not in the `write` line itself. Walk back from the action to the transformation that the evidence points to.
- If `call_site` is a Java frame (`... at NativeMethodAccessorImpl.java:0`), the job does not use `spark_step`. Infer the step from the stage order and the plan operators, and say that you inferred it.

## 4. Answer in this format

```
Diagnosis: <one sentence: root cause, in which stage, from which code>
Category: infrastructure | execution | code
Evidence:
- <metric = value (threshold)>, e.g. stage 4: max task 13.8 s vs median 0.98 s (p95/median 14.1 > 5)
- <config or plan fact>, e.g. SortMergeJoin with autoBroadcastJoinThreshold=-1, AQE off
Fix (diff):
<unified diff of the job file>
Expected effect: <what the metrics should look like after the fix, and how to check it>
```

Rules:
- **One root cause.** Mention secondary issues in one line after the expected effect.
- **Expected effect is a prediction, not a measured result.** Name the check: re-run the job, then run the diagnose command again on the new log. Never claim a speed-up you did not measure.
- Prefer the smallest fix that removes the cause:
  - broadcast a small side before salting;
  - use a built-in function before a pandas UDF;
  - fix one config line before rewriting the job.

## Known examples (for calibration)

| Job | Root cause | Fix |
|---|---|---|
| `bad_jobs/skewed_join.py` | P2 skew: Rome rows in one sort-merge partition | pre-aggregate activities per destination, then `F.broadcast` (see `experimentation/jobs/fixed_join_job.py`) |
| `bad_jobs/too_few_partitions.py` | `spark.sql.shuffle.partitions=1`: 1 task on 4 cores | partitions ≥ cores (or AQE on) |
| `bad_jobs/memory_spill.py` | `spark.memory.fraction=0.05`: sort/aggregation spills | default memory fraction, more partitions, avoid `collect_list` |
| `bad_jobs/python_udf.py` | `normalize` UDF: `BatchEvalPython` | `F.lower(F.trim(F.col("query")))` |

`make eval-debugger` checks that the rule-based pre-diagnosis finds all four. Your write-up is reviewed by a person.
