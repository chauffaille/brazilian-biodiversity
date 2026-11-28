-- Pipeline monitoring: Bronze -> Silver batches.
select
    run_id, status, started_at, finished_at,
    round(extract(epoch from (finished_at - started_at))::numeric, 1) as duration_s,
    files_processed, records_read, rows_staged, rows_inserted, rows_updated, rows_skipped,
    rows_deleted, rows_rejected, stubs_created,
    coalesce((params ->> 'trial')::boolean, false) as is_trial,
    airflow_dag_id, airflow_run_id, left(error_message, 500) as error_message
from {{ source('metadata', 'processing_runs') }}
