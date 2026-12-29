"""Bad job 4: a Python UDF where a built-in exists. Known cause: python_udf.

`normalize` lower-cases and trims the search query: F.lower(F.trim(...)) does the same
inside the JVM. The UDF ships every row to a Python worker and back (BatchEvalPython).
"""

from __future__ import annotations

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from experimentation.jobs.common import OUTPUT_DIR
from experimentation.spark import mart_path, spark_session, spark_step

APP_NAME = "bad_python_udf"
KNOWN_CAUSE = "python_udf"


@F.udf(returnType=StringType())
def normalize(text: str | None) -> str | None:
    return text.strip().lower() if text is not None else None


def main() -> None:
    spark = spark_session(APP_NAME)
    requests = spark.read.parquet(mart_path("fct_ranking_requests"))
    copies = spark.range(5).withColumnRenamed("id", "copy")
    rows = requests.crossJoin(F.broadcast(copies))
    result = rows.withColumn("query_norm", normalize(F.col("query"))).select(
        "request_id", "copy", "query_norm"
    )
    with spark_step(spark, "normalize queries"):
        result.write.mode("overwrite").parquet(str(OUTPUT_DIR / "debugger_python_udf"))
    spark.stop()


if __name__ == "__main__":
    main()
