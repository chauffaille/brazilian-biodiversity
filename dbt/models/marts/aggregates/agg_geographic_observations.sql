{{ config(indexes=[{'columns': ['location_key'], 'unique': True}, {'columns': ['state_code']}]) }}
-- Geographic page: per location (state / municipality) totals and species richness. Distinct
-- counts (species, observers) cannot be summed from daily rows, so they are computed here.
select
    l.location_key,
    l.state_code,
    l.state_name,
    l.region,
    l.municipality_place_id,
    l.municipality_name,
    l.municipality_center_lat,
    l.municipality_center_lon,
    count(*)                                              as observations,
    count(*) filter (where f.is_research_grade)           as research_observations,
    count(*) filter (where f.is_obscured)                 as obscured_observations,
    count(distinct f.user_id)                             as observers,
    count(distinct coalesce(t.species_id, case when t.rank = 'species' then t.taxon_id end))
        filter (where f.is_research_grade)                as research_species,
    count(distinct t.taxon_id)                            as distinct_taxa,
    count(*) filter (where t.is_threatened_iucn)          as threatened_species_observations,
    min(f.observed_on)                                    as first_observed_on,
    max(f.observed_on)                                    as last_observed_on
from {{ ref('fact_observations') }} f
join {{ ref('dim_location') }} l using (location_key)
left join {{ ref('dim_taxon') }} t using (taxon_key)
group by 1, 2, 3, 4, 5, 6, 7, 8
