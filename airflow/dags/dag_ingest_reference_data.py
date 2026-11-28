"""Ingest reference data into Bronze: places (/places/{ids}) and taxa (/taxa/{ids}) referenced by
observation pages already in Bronze. Each id is requested only once (metadata.reference_ids).

Schedule: env `INGEST_REFERENCE_SCHEDULE` (default `@daily`). The DAG is paused at creation.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from bbi_callbacks import record_task_failure
from airflow.sdk import Param, dag, get_current_context, task

SCHEDULE = os.environ.get("INGEST_REFERENCE_SCHEDULE", "@daily") or None


@dag(
    dag_id="dag_ingest_reference_data",
    schedule=SCHEDULE,
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": record_task_failure, "retries": 2, "retry_delay": timedelta(minutes=10),
                  "execution_timeout": timedelta(hours=4)},
    tags=["ingestion", "bronze", "reference", "phase3"],
    doc_md=__doc__,
    params={
        "entities": Param(["places", "taxa"], type="array",
                          items={"type": "string", "enum": ["places", "taxa"]}),
        "max_requests": Param(None, type=["null", "integer"], minimum=1,
                              description="cap on API calls for this run"),
    },
)
def dag_ingest_reference_data():
    @task
    def ingest_reference() -> dict:
        from airflow.exceptions import AirflowException
        from ingestion import runner

        ctx = get_current_context()
        p = ctx["params"]
        out = runner.reference_data(entities=p["entities"], max_requests=p["max_requests"],
                                    airflow_dag_id=ctx["dag"].dag_id,
                                    airflow_run_id=ctx["run_id"])
        for r in out["runs"].values():
            r.pop("files", None)
        if any(r.get("status") == "failed" for r in out["runs"].values()):
            raise AirflowException(f"reference run failed: {out}")
        return out

    ingest_reference()


dag_ingest_reference_data()
