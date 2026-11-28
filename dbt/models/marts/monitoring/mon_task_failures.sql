-- Pipeline monitoring: failed Airflow task tries (recorded by on_failure_callback).
select failure_id, dag_id, task_id, run_id, try_number, max_tries, left(exception, 500) as exception,
       log_url, failed_at
from {{ source('metadata', 'task_failures') }}
