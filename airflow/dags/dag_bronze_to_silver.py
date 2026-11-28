"""Bronze -> Silver: process `pending` Bronze files (metadata.ingestion_files) with PySpark and
merge them into the PostgreSQL `silver` schema.

* Independent of ingestion: it only reads Bronze + metadata. A failure here never re-extracts
  from the API; the failed batch's files stay `pending` and its staging rows are removed.
* One batch = one processing run = one merge transaction (metadata.processing_runs).
* Schedule: env `BRONZE_TO_SILVER_SCHEDULE` (default `30 * * * *`). The DAG is paused at creation.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from bbi_callbacks import record_task_failure
from airflow.sdk import Asset, Param, dag

SCHEDULE = os.environ.get("BRONZE_TO_SILVER_SCHEDULE", "30 * * * *") or None
# emitted on success; dag_silver_to_gold is scheduled on it
SILVER_ASSET = Asset("postgres://postgres:5432/biodiversity_dw/silver/observations", group="biodiversity")


@dag(
    dag_id="dag_bronze_to_silver",
    schedule=SCHEDULE,
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": record_task_failure, "retries": 2, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(hours=3)},
    tags=["processing", "silver", "spark", "phase4"],
    doc_md=__doc__,
    params={
        "batch_size": Param(120, type="integer", minimum=1, maximum=1000,
                            description="Bronze files per batch / merge transaction"),
        "max_batches": Param(0, type="integer", minimum=0, description="0 = all pending"),
        "entities": Param("places,taxa,observations", type="string"),
        "include_loaded": Param(False, type="boolean",
                                description="reprocess already loaded files (idempotency check)"),
    },
)
def dag_bronze_to_silver():
    BashOperator(
        task_id="spark_bronze_to_silver",
        bash_command=(
            "bash /opt/airflow/spark/jobs/run_bronze_to_silver.sh "
            "--batch-size {{ params.batch_size }} --max-batches {{ params.max_batches }} "
            "--entities {{ params.entities }} "
            "{{ '--include-loaded' if params.include_loaded else '' }} "
            "--airflow-dag-id {{ dag.dag_id }} --airflow-run-id '{{ run_id }}'"),
        outlets=[SILVER_ASSET],
    )


dag_bronze_to_silver()
