-- Pipeline monitoring: one-row KPI card for the Power BI monitoring page.
select
    (select max(finished_at) from {{ source('metadata', 'pipeline_runs') }} where status = 'success')       as last_ingestion_success_at,
    (select max(finished_at) from {{ source('metadata', 'processing_runs') }} where status = 'success')     as last_silver_success_at,
    (select max(finished_at) from {{ source('metadata', 'transformation_runs') }} where status = 'success') as last_gold_success_at,
    (select count(*) from {{ source('metadata', 'ingestion_files') }} where status = 'pending')             as bronze_files_pending,
    (select count(*) from {{ source('metadata', 'ingestion_files') }} where status = 'loaded')              as bronze_files_loaded,
    (select count(*) from {{ source('metadata', 'pipeline_runs') }} where status = 'failed'
       and started_at > now() - interval '7 days')                                                          as ingestion_failures_7d,
    (select count(*) from {{ source('metadata', 'processing_runs') }} where status = 'failed'
       and started_at > now() - interval '7 days')                                                          as silver_failures_7d,
    (select count(*) from {{ source('metadata', 'rejected_records') }} where severity = 'reject')           as rejected_records_total,
    (select count(*) from {{ source('metadata', 'api_requests') }}
       where requested_at >= date_trunc('day', now() at time zone 'utc') at time zone 'utc')                as api_requests_today,
    (select max(watermark_ts) from {{ source('metadata', 'ingestion_watermarks') }}
       where pipeline = 'observations_incremental')                                                         as incremental_watermark,
    now()                                                                                                   as refreshed_at
