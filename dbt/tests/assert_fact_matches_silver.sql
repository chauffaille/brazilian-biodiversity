-- Completeness: every live Silver observation is in the fact table and vice versa.
select 'missing_in_gold' as issue, o.observation_id
from {{ ref('stg_observations') }} o
left join {{ ref('fact_observations') }} f using (observation_id)
where f.observation_id is null
union all
select 'extra_in_gold', f.observation_id
from {{ ref('fact_observations') }} f
left join {{ ref('stg_observations') }} o using (observation_id)
where o.observation_id is null
