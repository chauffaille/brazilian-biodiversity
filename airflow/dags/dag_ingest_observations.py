"""Ingest iNaturalist observations (Brazil) into Bronze (MinIO, .json.gz).

* Scheduled runs: **incremental** (`updated_since` = last watermark - overlap).
* Manual runs: trigger with `mode=full` + `start_date` / `end_date` for a historical load by
  `created_d1`/`created_d2` windows. Completed windows are skipped; interrupted windows resume
  from their `id_above` checkpoint.

Schedule: env `INGEST_OBSERVATIONS_SCHEDULE` (default `@hourly`). The DAG is paused at creation.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone

from bbi_callbacks import record_task_failure
from airflow.sdk import Param, dag, get_current_context, task

SCHEDULE = os.environ.get("INGEST_OBSERVATIONS_SCHEDULE", "@hourly") or None
_today = date.today()


@dag(
    dag_id="dag_ingest_observations",
    schedule=SCHEDULE,
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": record_task_failure, "retries": 2, "retry_delay": timedelta(minutes=5),
                  "retry_exponential_backoff": True,
                  "execution_timeout": timedelta(hours=6)},
    dagrun_timeout=timedelta(hours=8),
    tags=["ingestion", "bronze", "phase3"],
    doc_md=__doc__,
    params={
        "mode": Param("incremental", enum=["incremental", "full"]),
        # full load
        "start_date": Param((_today - timedelta(days=730)).isoformat(), type="string",
                            format="date", description="full: first created date (UTC, incl.)"),
        "end_date": Param((_today - timedelta(days=1)).isoformat(), type="string", format="date",
                          description="full: last created date (UTC, incl.)"),
        "window_days": Param(1, type="integer", minimum=1, maximum=31),
        "max_pages": Param(None, type=["null", "integer"], minimum=1,
                           description="full: stop after N pages (resume next run)"),
        "force": Param(False, type="boolean", description="full: re-extract complete windows"),
        # both
        "place_id": Param(6878, type="integer"),
        "quality_grade": Param("research", type=["null", "string"],
                               description="full default research; incremental uses "
                                           "incremental_quality_grade"),
        "incremental_quality_grade": Param(None, type=["null", "string"],
                                           description="null = any grade (captures downgrades)"),
        "per_page": Param(200, type="integer", minimum=1, maximum=200),
        # incremental
        "overlap_hours": Param(2.0, type="number", minimum=0),
        "initial_lookback_hours": Param(24.0, type="number", minimum=1),
    },
)
def dag_ingest_observations():
    @task
    def ingest() -> dict:
        from airflow.exceptions import AirflowException
        from ingestion import runner

        ctx = get_current_context()
        p = ctx["params"]
        ids = {"airflow_dag_id": ctx["dag"].dag_id, "airflow_run_id": ctx["run_id"]}
        if p["mode"] == "full":
            out = runner.observations_full(
                start_date=p["start_date"], end_date=p["end_date"], place_id=p["place_id"],
                quality_grade=p["quality_grade"], per_page=p["per_page"],
                window_days=p["window_days"], max_pages=p["max_pages"], force=p["force"], **ids)
        else:
            out = runner.observations_incremental(
                place_id=p["place_id"], quality_grade=p["incremental_quality_grade"],
                per_page=p["per_page"], overlap_hours=p["overlap_hours"],
                initial_lookback_hours=p["initial_lookback_hours"], **ids)
        out.pop("files", None)
        if out.get("status") == "failed":
            raise AirflowException(f"ingestion run failed: {out}")
        return out

    ingest()


dag_ingest_observations()
