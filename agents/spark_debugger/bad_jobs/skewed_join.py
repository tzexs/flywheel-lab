"""Bad job 1 (P2): a skewed sort-merge join. Known cause: skewed_join.

Same logic as experimentation/jobs/bad_join_job.py: requests x activities joined on
`destination` (Rome ~48% of requests), with broadcast joins and AQE switched off.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from experimentation.jobs.bad_join_job import BAD_CONF
from experimentation.jobs.common import OUTPUT_DIR, activities, requests
from experimentation.spark import spark_session, spark_step

APP_NAME = "bad_skewed_join"
KNOWN_CAUSE = "skewed_join"


def main() -> None:
    spark = spark_session(APP_NAME, BAD_CONF)
    joined = requests(spark).join(activities(spark), "destination")
    result = joined.groupBy("request_id").agg(F.avg("price_eur").alias("avg_price_eur"))
    with spark_step(spark, "write request supply"):
        result.write.mode("overwrite").parquet(str(OUTPUT_DIR / "debugger_skewed_join"))
    spark.stop()


if __name__ == "__main__":
    main()
