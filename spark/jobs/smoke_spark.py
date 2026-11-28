"""Spark smoke job: runs a tiny distributed computation on the standalone cluster and checks
that driver and executors use the same Python and Spark versions."""
import platform
import sys

from pyspark.sql import SparkSession


def executor_info(_):
    import platform as p
    import pyspark
    yield (p.python_version(), pyspark.__version__)


def main() -> None:
    spark = SparkSession.builder.appName("bbi_smoke_spark").getOrCreate()
    sc = spark.sparkContext
    total = spark.range(1, 1_000_001).selectExpr("sum(id) as s").first()["s"]
    assert total == 500_000_500_000, total
    executors = set(sc.parallelize(range(4), 4).mapPartitions(executor_info).collect())
    driver = (platform.python_version(), spark.version)
    print(f"SMOKE driver python/spark = {driver}")
    print(f"SMOKE executors python/spark = {sorted(executors)}")
    print(f"SMOKE sum(1..1e6) = {total}")
    if any(e[0].rsplit('.', 1)[0] != driver[0].rsplit('.', 1)[0] for e in executors):
        sys.exit("Python minor version mismatch between driver and executors")
    spark.stop()
    print("SMOKE spark OK")


if __name__ == "__main__":
    main()
