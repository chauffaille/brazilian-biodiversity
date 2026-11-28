-- Pipeline monitoring: everything that needs attention (stuck runs, pending/stalled Bronze
-- files, incomplete full-load windows, failures and DQ gate failures of the last 7 days).
select issue, layer, ref, detail, since, round(extract(epoch from age) / 3600.0, 1) as age_hours
from {{ source('metadata', 'v_pipeline_issues') }}
