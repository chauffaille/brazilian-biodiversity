"""Silver -> Gold with dbt Core: deps, seed, snapshot, run, test, source freshness.

Scheduling: **Asset-driven**. `dag_data_quality` emits the `observations_validated` asset when
Silver passed every error-severity check, so this DAG runs after each Silver load that passed
the quality gate (Bronze -> Silver -> quality -> Gold). An asset is used rather than an
ExternalTaskSensor because it needs no sensor worker slot (LocalExecutor, parallelism 4), keeps
both DAGs independently triggerable, and does not depend on matching schedules / logical dates.
Manual runs are allowed (`full_refresh` param).

Every run is recorded in metadata.transformation_runs (see dbt/scripts/run_dbt.py).
The DAG is paused at creation.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from bbi_callbacks import record_task_failure
from airflow.sdk import Asset, Param, dag

# emitted by dag_data_quality only when no error-severity check failed (quality gate)
VALIDATED_ASSET = Asset("postgres://postgres:5432/biodiversity_dw/silver/observations_validated",
                        group="biodiversity")


@dag(
    dag_id="dag_silver_to_gold",
    schedule=[VALIDATED_ASSET],
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"on_failure_callback": record_task_failure, "retries": 1, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(hours=1)},
    tags=["transformation", "gold", "dbt", "phase5"],
    doc_md=__doc__,
    params={
        "steps": Param("deps,seed,snapshot,run,test,source", type="string"),
        "full_refresh": Param(False, type="boolean"),
    },
)
def dag_silver_to_gold():
    BashOperator(
        task_id="dbt_build_gold",
        bash_command=(
            "python /opt/airflow/dbt/scripts/run_dbt.py --steps {{ params.steps }} "
            "{{ '--full-refresh' if params.full_refresh else '' }} "
            "--airflow-dag-id {{ dag.dag_id }} --airflow-run-id '{{ run_id }}'"),
    )


dag_silver_to_gold()
