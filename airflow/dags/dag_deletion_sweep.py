"""Deletion detection sweep (Phase 6): re-check Silver observation ids against the API with an
id-only query and flag the ones iNaturalist no longer returns (`is_deleted_in_source`).

Budget-aware: `max_requests` × 200 ids per run, least recently checked first, so successive
runs cover the whole table. On success it emits the Silver asset: data quality, then Gold, run
and remove the deleted observations from the facts.

Schedule: env `DELETION_SWEEP_SCHEDULE` (default weekly, Sunday 04:00 UTC). Paused at creation.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from bbi_callbacks import record_task_failure
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, Param, dag

SCHEDULE = os.environ.get("DELETION_SWEEP_SCHEDULE", "0 4 * * 0") or None
SILVER_ASSET = Asset("postgres://postgres:5432/biodiversity_dw/silver/observations", group="biodiversity")


@dag(
    dag_id="dag_deletion_sweep",
    schedule=SCHEDULE,
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": record_task_failure, "retries": 1,
                  "retry_delay": timedelta(minutes=15), "execution_timeout": timedelta(hours=1)},
    tags=["maintenance", "deletions", "phase6"],
    doc_md=__doc__,
    params={"max_requests": Param(50, type="integer", minimum=1, maximum=2000,
                                  description="API calls for this run (200 ids each)")},
)
def dag_deletion_sweep():
    BashOperator(task_id="deletion_sweep",
                 bash_command="python -m ops.cli deletion-sweep --max-requests {{ params.max_requests }}",
                 outlets=[SILVER_ASSET])


dag_deletion_sweep()
