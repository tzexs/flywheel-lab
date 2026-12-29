"""The fixed version of bad_join_job.py: same output, no skewed shuffle.

The fix:
1. Aggregate activities to one row per destination first (a dozen rows), because the
   question only needs destination-level numbers.
2. Broadcast that tiny table: every task joins its requests locally, nothing is
   shuffled by destination, so Rome's size no longer lands on one task.
Spark's defaults (AQE on, auto-broadcast) would also do (2) by themselves; the
broadcast hint makes it explicit and independent of configuration.

    uv run python -m experimentation.jobs.fixed_join_job
"""

from __future__ import annotations

from pyspark.sql import functions as F

from experimentation.jobs.bad_join_job import BAD_CONF
from experimentation.jobs.common import OUTPUT_DIR, activities, requests, timed
from experimentation.spark import spark_session, spark_step


def main() -> None:
    # Same configuration as the bad job, so the difference is only the code.
    spark = spark_session("fixed_join_job", BAD_CONF)

    def job() -> None:
        supply = (
            activities(spark)
            .groupBy("destination")
            .agg(F.count("*").alias("n_activities"), F.avg("price_eur").alias("avg_price_eur"))
        )
        result = requests(spark).join(F.broadcast(supply), "destination")
        result.write.mode("overwrite").parquet(str(OUTPUT_DIR / "request_destination_supply_fixed"))

    with spark_step(spark, "aggregate activities, broadcast join, write"):
        timed("fixed_join_job", job)
    spark.stop()


if __name__ == "__main__":
    main()
