-- Pipeline monitoring: dbt runs (Silver -> Gold) recorded by dag_silver_to_gold.
select run_id, status, started_at, finished_at, elapsed_s, dbt_command, models_ok, models_error,
       tests_pass, tests_warn, tests_fail, snapshots_ok, airflow_run_id,
       left(error_message, 500) as error_message
from {{ source('metadata', 'transformation_runs') }}
