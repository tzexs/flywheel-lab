"""Bad job 2: too few shuffle partitions. Known cause: too_few_shuffle_partitions.

A wide aggregation over all search requests (x 20 to make it measurable) runs with
spark.sql.shuffle.partitions=1 and AQE off: the whole shuffle lands on ONE task while
the other cores sit idle.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from experimentation.jobs.common import OUTPUT_DIR
from experimentation.spark import mart_path, spark_session, spark_step

APP_NAME = "bad_too_few_partitions"
KNOWN_CAUSE = "too_few_shuffle_partitions"
CONF = {"spark.sql.shuffle.partitions": "1", "spark.sql.adaptive.enabled": "false"}


def main() -> None:
    spark = spark_session(APP_NAME, CONF)
    requests = spark.read.parquet(mart_path("fct_ranking_requests"))
    copies = spark.range(20).withColumnRenamed("id", "copy")
    wide = requests.crossJoin(F.broadcast(copies)).withColumn(
        "key", F.concat_ws(":", "request_id", "copy")
    )
    result = wide.groupBy("key").agg(F.sum("n_clicks").alias("clicks"), F.max("ndcg_at_10"))
    with spark_step(spark, "aggregate clicks per request copy"):
        result.write.mode("overwrite").parquet(str(OUTPUT_DIR / "debugger_too_few_partitions"))
    spark.stop()


if __name__ == "__main__":
    main()
