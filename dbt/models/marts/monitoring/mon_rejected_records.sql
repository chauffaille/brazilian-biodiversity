-- Pipeline monitoring: rejects / warnings and schema drift per processing run.
select 'reject_or_warning' as kind, r.run_id, r.entity, r.severity as detail, r.reason,
       count(*) as occurrences, min(r.file_path) as sample_file, max(r.created_at) as last_seen_at
from {{ source('metadata', 'rejected_records') }} r
group by r.run_id, r.entity, r.severity, r.reason
union all
select 'schema_drift', d.run_id, d.entity, d.drift_type, d.field_path,
       count(*), min(d.sample_file), max(d.detected_at)
from {{ source('metadata', 'schema_drift') }} d
group by d.run_id, d.entity, d.drift_type, d.field_path
