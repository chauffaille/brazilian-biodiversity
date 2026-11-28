-- Pipeline monitoring: deletion sweeps and the share of Silver observations checked so far.
select c.run_id, c.status, c.started_at, c.finished_at, c.max_requests, c.requests_made,
       c.ids_checked, c.deleted_found, c.restored, c.batches_aborted, left(c.error_message, 500) as error_message,
       (select count(*) from {{ source('silver', 'observations') }} where deletion_checked_at is not null) as observations_ever_checked,
       (select count(*) from {{ source('silver', 'observations') }} where is_deleted_in_source) as observations_flagged_deleted
from {{ source('metadata', 'deletion_checks') }} c
