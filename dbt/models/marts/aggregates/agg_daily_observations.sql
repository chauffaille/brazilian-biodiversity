{{ config(indexes=[{'columns': ['observed_date_key']}, {'columns': ['state_code']}]) }}
-- Overview page: daily trend by state, quality grade and iconic group. Additive measures only
-- (distinct counts are not additive and live in the other aggregates).
select
    f.observed_date_key,
    f.observed_on,
    l.state_code,
    l.state_name,
    f.quality_grade_key,
    coalesce(t.iconic_taxon_name, 'Unknown')            as iconic_taxon_name,
    count(*)                                            as observations,
    count(*) filter (where f.is_research_grade)         as research_observations,
    count(*) filter (where f.is_obscured)               as obscured_observations,
    count(*) filter (where f.open_license_photo_count > 0) as observations_with_open_photo,
    sum(f.identifications_count)                        as identifications
from {{ ref('fact_observations') }} f
left join {{ ref('dim_location') }} l using (location_key)
left join {{ ref('dim_taxon') }} t using (taxon_key)
where f.observed_on is not null
group by 1, 2, 3, 4, 5, 6
