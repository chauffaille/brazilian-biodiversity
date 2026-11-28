"""Phase 2 smoke DAG: proves Airflow can reach PostgreSQL (biodiversity_dw) and MinIO (bronze)."""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone

from airflow.sdk import dag, task

EXPECTED_SCHEMAS = {"metadata", "staging", "silver", "gold"}
EXPECTED_METADATA_TABLES = {"pipeline_runs", "ingestion_files", "ingestion_watermarks",
                            "reference_ids", "api_requests", "data_quality_results"}


@dag(
    dag_id="smoke_test_connections",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["smoke", "phase2"],
    doc_md=__doc__,
)
def smoke_test_connections():
    @task
    def check_postgres() -> dict:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="biodiversity_dw")
        db, user, version = hook.get_first("select current_database(), current_user, version()")
        # pg_namespace, not information_schema.schemata: the latter only lists schemas the
        # current role has privileges on, and etl_user has (by design) no access to gold.
        schemas = {r[0] for r in hook.get_records("select nspname from pg_namespace")}
        tables = {r[0] for r in hook.get_records(
            "select table_name from information_schema.tables where table_schema = 'metadata'")}
        missing = (EXPECTED_SCHEMAS - schemas) | (EXPECTED_METADATA_TABLES - tables)
        if missing:
            raise ValueError(f"missing schemas/tables: {sorted(missing)}")
        return {"database": db, "user": user, "server": version.split(",")[0],
                "metadata_tables": sorted(tables)}

    @task
    def check_minio() -> dict:
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        bucket = os.environ.get("BRONZE_BUCKET", "bronze")
        hook = S3Hook(aws_conn_id="minio_s3")
        if not hook.check_for_bucket(bucket):
            raise ValueError(f"bucket {bucket!r} not found")
        key = "_smoke/airflow_smoke_test.json"
        payload = json.dumps({"written_at": datetime.now(timezone.utc).isoformat()})
        hook.load_string(payload, key=key, bucket_name=bucket, replace=True)
        read_back = hook.read_key(key=key, bucket_name=bucket)
        hook.delete_objects(bucket=bucket, keys=[key])
        if read_back != payload:
            raise ValueError("read-back mismatch")
        return {"bucket": bucket, "write_read_delete": "ok"}

    check_postgres()
    check_minio()


smoke_test_connections()
