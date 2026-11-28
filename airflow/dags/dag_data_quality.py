"""Data quality gate between Silver and Gold (Phase 6).

Runs after every successful Bronze -> Silver run (Asset `silver/observations`, emitted by
`dag_bronze_to_silver` and `dag_deletion_sweep`), or manually.

1. `close_stuck_runs`: closes metadata rows stuck in `running` past their timeout.
2. `gx_checks`: Great Expectations suites on Silver (see src/quality/checks.py). Results go to
   metadata.data_quality_results / dq_runs; row-level findings to metadata.rejected_records.
   * any **error**-severity failure -> exit code 2 -> the task fails -> the
     `observations_validated` asset is NOT emitted -> **Gold does not run** on unvalidated data;
   * **warn**-severity failures are recorded only; the asset is emitted and Gold runs.

Why this shape: one gate task with an explicit exit code keeps the rule simple and visible in
Airflow (red = Gold blocked). Warnings never page anyone but are on the monitoring page.
The DAG is paused at creation.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from bbi_callbacks import record_task_failure
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag

SILVER_ASSET = Asset("postgres://postgres:5432/biodiversity_dw/silver/observations", group="biodiversity")
VALIDATED_ASSET = Asset("postgres://postgres:5432/biodiversity_dw/silver/observations_validated",
                        group="biodiversity")


@dag(
    dag_id="dag_data_quality",
    schedule=[SILVER_ASSET],
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": record_task_failure, "retries": 0,
                  "execution_timeout": timedelta(minutes=30)},
    dagrun_timeout=timedelta(minutes=45),
    tags=["quality", "observability", "phase6"],
    doc_md=__doc__,
)
def dag_data_quality():
    close_stuck = BashOperator(task_id="close_stuck_runs",
                               bash_command="python -m ops.cli close-stuck")
    gx_checks = BashOperator(
        task_id="gx_checks",
        bash_command="$GX_PYTHON -m quality.run --trigger asset --airflow-run-id '{{ run_id }}'",
        outlets=[VALIDATED_ASSET],
    )
    close_stuck >> gx_checks


dag_data_quality()
