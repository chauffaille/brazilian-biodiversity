-- Pipeline monitoring: latest result of every data-quality check (GX suites and the
-- pre-merge staging gate), with the run it belongs to.
select distinct on (r.check_name)
    r.check_name, r.suite, r.table_name, r.severity, r.success, r.status, r.observed_value,
    r.failed_rows, r.details as description, r.checked_at, r.dq_run_id,
    d.gate_passed as run_gate_passed
from {{ source('metadata', 'data_quality_results') }} r
left join {{ source('metadata', 'dq_runs') }} d using (dq_run_id)
where r.suite is not null and r.suite <> 'test'   -- injected gate-test checks are not monitoring data
order by r.check_name, r.checked_at desc
