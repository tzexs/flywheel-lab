"""A deliberately slow job (P2 skew). Compare with fixed_join_job.py.

Question: for every search request, how many activities does its destination offer,
and at what average price? (`request_destination_supply`)

What is wrong:
1. It joins every request to every activity of its destination (row x row), and only
   then aggregates back to one row per request. Rome has ~48% of the requests and
   ~400 activities, so the join produces tens of millions of Rome rows.
2. Broadcast joins and AQE are switched off, so Spark does a sort-merge join: all
   rows with the same key go to ONE shuffle partition. The Rome partition is far
   bigger than the others: one task runs much longer than the rest (skew).

    uv run python -m experimentation.jobs.bad_join_job
"""

from __future__ import annotations

from pyspark.sql import functions as F

from experimentation.jobs.common import OUTPUT_DIR, activities, requests, timed
from experimentation.spark import spark_session, spark_step

BAD_CONF = {
    "spark.sql.autoBroadcastJoinThreshold": "-1",  # never broadcast
    "spark.sql.adaptive.enabled": "false",  # no AQE skew-join splitting
}


def main() -> None:
    spark = spark_session("bad_join_job", BAD_CONF)

    def job() -> None:
        joined = requests(spark).join(activities(spark), "destination")  # row x row
        result = joined.groupBy("request_id", "destination").agg(
            F.count("*").alias("n_activities"), F.avg("price_eur").alias("avg_price_eur")
        )
        result.write.mode("overwrite").parquet(str(OUTPUT_DIR / "request_destination_supply_bad"))

    with spark_step(spark, "join requests x activities, aggregate, write"):
        timed("bad_join_job", job)
    spark.stop()


if __name__ == "__main__":
    main()
