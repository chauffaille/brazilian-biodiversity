"""Write Silver-shaped DataFrames into run-scoped staging tables over JDBC (append only)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .processing_repo import PgConfig
from .table_specs import SPECS


def write_staging(df: DataFrame, table: str, run_id: str, pg: PgConfig,
                  num_partitions: int = 2) -> None:
    spec = SPECS[table]
    out = df.select(*spec.staged_columns).withColumn("etl_run_id", F.lit(run_id))
    out.coalesce(num_partitions).write.jdbc(
        url=pg.jdbc_url, table=f"staging.{table}", mode="append",
        properties={"user": pg.user, "password": pg.password,
                    "driver": "org.postgresql.Driver", "batchsize": "5000",
                    # lets text values bind to uuid / timestamptz / char columns
                    "stringtype": "unspecified", "reWriteBatchedInserts": "true"})
