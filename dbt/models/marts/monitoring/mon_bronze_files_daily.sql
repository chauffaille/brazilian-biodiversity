-- Pipeline monitoring: Bronze files per day, entity and Silver load status.
select
    (registered_at at time zone 'UTC')::date as registered_date,
    entity,
    status,
    count(*)            as files,
    sum(record_count)   as records,
    sum(bytes_stored)   as bytes_stored,
    sum(bytes_raw)      as bytes_raw,
    max(silver_loaded_at) as last_silver_load_at
from {{ source('metadata', 'ingestion_files') }}
group by 1, 2, 3
