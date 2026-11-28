-- Pipeline monitoring: API usage per UTC day vs the 10,000 requests/day guidance.
select
    (requested_at at time zone 'UTC')::date                 as request_date,
    count(*)                                                as requests,
    count(*) filter (where status_code = 200)               as ok_requests,
    count(*) filter (where status_code = 429)               as rate_limited,
    count(*) filter (where status_code >= 500 or status_code is null) as server_or_network_errors,
    sum(retry_count)                                        as retries,
    round(avg(elapsed_ms))                                  as avg_latency_ms,
    sum(bytes)                                              as bytes_downloaded,
    round(100.0 * count(*) / 10000, 2)                      as pct_of_daily_guidance
from {{ source('metadata', 'api_requests') }}
group by 1
