{{ config(indexes=[{'columns': ['location_key'], 'unique': True}, {'columns': ['state_code']}]) }}
-- Grain: one row per (state, municipality) combination used by observations. This includes
-- state-only rows (obscured observations are never placed in a municipality) and an
-- "unknown" row. Coordinates are NOT part of this dimension: facts carry the public
-- (possibly obscured) point and its accuracy.
with combos as (
    select distinct state_place_id, municipality_place_id
    from {{ ref('int_observation_admin_places') }}
),
states as (
    select p.place_id, p.name, s.state_code, s.region, s.ibge_code
    from {{ ref('stg_places') }} p
    left join {{ ref('brazil_states') }} s on s.state_name = p.name
    where p.admin_level = 10 and p.is_brazil_admin
)
select
    {{ dbt_utils.generate_surrogate_key(['c.state_place_id', 'c.municipality_place_id']) }} as location_key,
    c.state_place_id,
    coalesce(st.name, 'Unknown')                         as state_name,
    st.state_code,
    st.region,
    st.ibge_code                                         as state_ibge_code,
    c.municipality_place_id,
    case when c.municipality_place_id is not null then coalesce(m.name, 'Unknown')
         when c.state_place_id is not null then '(state level only)'
         else 'Unknown' end                              as municipality_name,
    m.display_name                                       as municipality_display_name,
    (m.bbox_min_lat + m.bbox_max_lat) / 2                as municipality_center_lat,
    (m.bbox_min_lon + m.bbox_max_lon) / 2                as municipality_center_lon,
    c.municipality_place_id is not null                  as has_municipality
from combos c
left join states st on st.place_id = c.state_place_id
left join {{ ref('stg_places') }} m on m.place_id = c.municipality_place_id
