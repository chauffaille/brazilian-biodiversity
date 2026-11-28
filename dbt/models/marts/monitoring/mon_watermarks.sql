-- Pipeline monitoring: ingestion checkpoints and incremental watermarks.
select pipeline, scope_key, status, watermark_ts, last_id, updated_at,
       round(extract(epoch from (now() - coalesce(watermark_ts, updated_at))) / 3600.0, 1) as hours_since
from {{ source('metadata', 'ingestion_watermarks') }}
