-- Temporal consistency: an observation cannot be observed after it was uploaded.
-- Tolerance of 1 day: observed_on is a local date, created_at is UTC (Brazil is UTC-2..-5).
select observation_id, observed_on, created_at
from {{ ref('fact_observations') }}
where observed_on is not null
  and observed_on > (created_at at time zone 'UTC')::date + 1
