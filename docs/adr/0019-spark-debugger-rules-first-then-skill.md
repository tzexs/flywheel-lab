# 0019 — Spark debugger: a profiler and rules in code, the reasoning in a Claude Code skill

**Status:** accepted (phase 6)

## Context
The GetYourGuide Spark debugging post describes an AI agent that diagnoses slow Spark jobs. The lesson in that post is that raw logs overwhelm a model. What works is a compact profile plus an expert's decision tree, applied in order.

## Decision
- **The profiler is plain Python** (`agents/spark_debugger/profile_eventlog.py`). It turns an event log (JSON lines) into a small JSON profile. Per stage, it reports:
  - duration and task count;
  - task-duration median, p95 and max, and their ratios;
  - shuffle read and write, fetch wait;
  - spill to memory and disk, GC share;
  - input bytes, and the call site.
  It also reports the config, the cores, the physical-plan operators and the 3 slowest stages.
- **Call sites that point to Python.** PySpark stages are named after Java frames by default. `experimentation.spark.spark_step` sets Spark's `callSite.short` property, so a stage reads `write request supply at skewed_join.py:23`.
- **The decision tree is code first** (`diagnose.py`, thresholds in `thresholds.yml`). The checks run in a fixed order and stop at the first clear cause:
  1. infrastructure/config (too few shuffle partitions for the cores);
  2. execution (skew if p95/median > 5, then spill, then GC);
  3. code (Python UDF nodes, cartesian products).
- **The Claude Code skill** (`.claude/skills/spark-debugger/SKILL.md`) uses the same tree. It starts from the rule result and adds what rules cannot do well: reading the source at the call site, walking back from the action to the transformation, and writing a diff and an expected effect. Its output format is fixed: diagnosis, evidence with numbers, diff, expected effect.
- **Evaluation:**
  - `make eval-debugger` runs 4 broken jobs with known causes (P2 skewed join, 1 shuffle partition, spill under `memory.fraction=0.05`, a Python UDF) and checks the rule-based cause. The first run found 4/4.
  - The skill's free-text output is reviewed by hand, as in the GYG post: there is no reliable automatic grader for "is this diff the right fix".

## Alternatives considered
- *Give the model the whole event log*: tens of thousands of lines, slow and expensive, and the model anchors on noise.
- *Spark History Server REST API*: the same data, but it needs a running server. Event logs are files that CI and the skill can read directly.
- *An LLM-only diagnosis*: harder to test, and thresholds would be implicit. Rules make the expert knowledge explicit and diffable.

## Consequences
- Each rule is a few lines with a threshold in YAML. Tuning means changing a number and re-running the eval.
- The rules only see what event logs contain. Driver-side problems (`collect()` of large data) and external systems (slow storage) need the skill's code reading.
- With 8 tasks per stage, p95 is the max, so the skew rule checks both ratios.
