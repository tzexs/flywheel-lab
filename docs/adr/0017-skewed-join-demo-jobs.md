# 0017 — The P2 skewed-join jobs: what is "bad", what the fix is, and how they are measured

**Status:** accepted (phase 4)

## Context
Rome has about 48% of the search requests (P2). The spec asks for a deliberately inefficient Spark join that suffers from that skew, a fixed version, and event logs from both. The logs are the input for the M6 Spark debugger.

## Decision
- **The question both jobs answer:** for each search request, how many activities its destination offers and at what average price. The output is the same, and this is checked: 387,716 rows and an empty `EXCEPT`.
- **The bad job** (`experimentation/jobs/bad_join_job.py`) does two wrong things:
  - it joins requests to activities row by row and aggregates afterwards, which is a many-to-many on `destination`;
  - it runs with `autoBroadcastJoinThreshold=-1` and AQE off, so Spark sort-merges on the skewed key. One shuffle partition holds Rome's tens of millions of joined rows.
- **The fixed job** has the **same Spark configuration**, so the difference is only the code: it pre-aggregates activities to one row per destination and broadcasts that table.
- **Event logs** go to `data/spark-events/`, through one SparkSession builder (`experimentation/spark.py`).

## Alternatives considered
- *Salting the key*: the textbook fix when both sides are large. Here one side is tiny, so broadcast is simpler and is what a reviewer would ask for first. Salting is mentioned in the debugger's playbook.
- *Relying on AQE skew-join handling*: it works on Spark 3.x, but hides the problem, and the demo needs it visible.

## Consequences
- Times are measured, not assumed: `make spark-jobs` prints them. The first local run took 18.7 s (bad) and 6.0 s (fixed) on the owner's laptop. That includes Spark startup, so the true gap in the join itself is larger.
- The data is small, so the absolute gap is seconds. The event log shows the skew as one task much longer than the median, which is what M6 detects.
