{{ config(severity='warn') }}
-- Data quality (warning): observation dates before 1900 are almost always client default-date
-- bugs (e.g. 1899-11-29). They are kept, but surfaced.
select observation_id, observed_on, created_at
from {{ ref('fact_observations') }}
where observed_on < date '1900-01-01'
