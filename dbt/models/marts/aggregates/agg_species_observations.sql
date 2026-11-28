{{ config(indexes=[{'columns': ['species_taxon_id'], 'unique': True}, {'columns': ['family_name']}]) }}
-- Species catalog page: one row per species (observations at species rank or below roll up
-- to their species). The cover photo is the most-faved openly licensed photo of a
-- research-grade observation. All-rights-reserved photos are never exposed.
with obs as (
    select f.*, coalesce(t.species_id, case when t.rank = 'species' then t.taxon_id end) as species_taxon_id
    from {{ ref('fact_observations') }} f
    join {{ ref('dim_taxon') }} t using (taxon_key)
),
photo as (
    select distinct on (species_taxon_id)
        species_taxon_id, cover_photo_url, cover_photo_license, cover_photo_attribution,
        observation_id as cover_photo_observation_id
    from obs
    where cover_photo_url is not null
    order by species_taxon_id, is_research_grade desc, faves_count desc nulls last, observation_id
)
select
    o.species_taxon_id,
    {{ dbt_utils.generate_surrogate_key(['o.species_taxon_id']) }} as taxon_key,
    s.scientific_name,
    s.common_name_pt_br,
    s.common_name_en,
    s.iconic_taxon_name,
    s.kingdom_name, s.class_name, s.order_name, s.family_name, s.genus_name,
    s.iucn_status,
    s.is_threatened_iucn,
    s.brazil_status,
    s.establishment_means_brazil,
    count(*)                                         as observations,
    count(*) filter (where o.is_research_grade)      as research_observations,
    count(distinct o.user_id)                        as observers,
    count(distinct o.state_place_id)                 as states,
    min(o.observed_on)                               as first_observed_on,
    max(o.observed_on)                               as last_observed_on,
    p.cover_photo_url,
    p.cover_photo_license,
    p.cover_photo_attribution,
    p.cover_photo_observation_id
from obs o
join {{ ref('dim_taxon') }} s on s.taxon_id = o.species_taxon_id
left join photo p using (species_taxon_id)
where o.species_taxon_id is not null
group by o.species_taxon_id, s.scientific_name, s.common_name_pt_br, s.common_name_en,
         s.iconic_taxon_name, s.kingdom_name, s.class_name, s.order_name, s.family_name,
         s.genus_name, s.iucn_status, s.is_threatened_iucn, s.brazil_status,
         s.establishment_means_brazil, p.cover_photo_url, p.cover_photo_license,
         p.cover_photo_attribution, p.cover_photo_observation_id
