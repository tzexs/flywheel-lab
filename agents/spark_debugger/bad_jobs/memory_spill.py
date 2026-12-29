"""Bad job 3: memory spill. Known cause: memory_spill.

A large sort-based aggregation (collect_list per visitor over requests x 10) with very
little execution memory (spark.memory.fraction=0.05): sorts and aggregation buffers do
not fit, so Spark spills them to disk.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from experimentation.jobs.common import OUTPUT_DIR
from experimentation.spark import mart_path, spark_session, spark_step

APP_NAME = "bad_memory_spill"
KNOWN_CAUSE = "memory_spill"
CONF = {"spark.memory.fraction": "0.05", "spark.driver.memory": "1g"}


def main() -> None:
    spark = spark_session(APP_NAME, CONF)
    requests = spark.read.parquet(mart_path("fct_ranking_requests"))
    copies = spark.range(10).withColumnRenamed("id", "copy")
    big = requests.crossJoin(F.broadcast(copies))
    result = (
        big.groupBy("request_id", "copy")
        .agg(F.collect_list("query").alias("queries"), F.collect_list("ndcg_at_10").alias("ndcgs"))
        .orderBy("request_id")
    )
    with spark_step(spark, "collect queries per request"):
        result.write.mode("overwrite").parquet(str(OUTPUT_DIR / "debugger_memory_spill"))
    spark.stop()


if __name__ == "__main__":
    main()
