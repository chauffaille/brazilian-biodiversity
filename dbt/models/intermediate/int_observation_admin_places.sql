-- State (admin_level 10) and municipality (admin_level 20) of each observation, from the
-- places that contain it. For obscured observations the public point is randomised inside a
-- ~0.2 deg cell (~30 km), so the municipality is NOT assigned: state level only.
with admin as (
    select op.observation_id, p.place_id, p.admin_level
    from {{ ref('stg_observation_places') }} op
    join {{ ref('stg_places') }} p using (place_id)
    where p.is_brazil_admin and p.admin_level in (10, 20)
),
picked as (
    select
        observation_id,
        min(place_id) filter (where admin_level = 10) as state_place_id,
        min(place_id) filter (where admin_level = 20) as municipality_place_id
    from admin
    group by observation_id
)
select
    o.observation_id,
    pk.state_place_id,
    case when o.is_obscured then null else pk.municipality_place_id end as municipality_place_id,
    o.is_obscured
from {{ ref('stg_observations') }} o
left join picked pk using (observation_id)
