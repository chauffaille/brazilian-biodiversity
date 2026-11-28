{{ config(indexes=[{'columns': ['observation_id']}, {'columns': ['place_id']}]) }}
-- Many-to-many: every place that contains an observation (admin units, biomes, protected
-- areas, community places). Lets Power BI filter by any iNaturalist place.
select
    op.observation_id,
    op.place_id,
    p.name          as place_name,
    p.display_name  as place_display_name,
    p.place_type,
    p.admin_level,
    coalesce(p.is_brazil_admin, false) as is_brazil_admin,
    coalesce(p.is_stub, true)          as is_place_stub
from {{ ref('stg_observation_places') }} op
join {{ ref('stg_observations') }} o using (observation_id)
left join {{ ref('stg_places') }} p using (place_id)
