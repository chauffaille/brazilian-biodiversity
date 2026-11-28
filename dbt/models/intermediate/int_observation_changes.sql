-- Latest Silver write touching an observation or its children: drives the incremental facts
-- (an observation row is not rewritten when only a child changed, e.g. a new identification).
with c as (
    select observation_id, etl_updated_at from {{ ref('stg_observations') }}
    union all
    select observation_id, max(etl_updated_at) from {{ ref('stg_identifications') }} group by 1
    union all
    select observation_id, max(etl_updated_at) from {{ ref('stg_photos') }} group by 1
    union all
    select observation_id, max(etl_updated_at) from {{ ref('stg_observation_places') }} group by 1
)
select c.observation_id, max(c.etl_updated_at) as last_change_at
from c
join {{ ref('stg_observations') }} o using (observation_id)
group by c.observation_id
