-- Pipeline monitoring: ingestion runs (API -> Bronze).
select
    run_id, pipeline, entity, mode, status, started_at, finished_at,
    round(extract(epoch from (finished_at - started_at))::numeric, 1) as duration_s,
    pages_written, records_written, bytes_written, requests_made,
    airflow_dag_id, airflow_run_id, left(error_message, 500) as error_message
from {{ source('metadata', 'pipeline_runs') }}
