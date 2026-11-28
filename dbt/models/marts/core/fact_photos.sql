{{ config(indexes=[{'columns': ['photo_id', 'observation_id'], 'unique': True},
                   {'columns': ['species_id']}, {'columns': ['genus_id']}]) }}
-- Grain: one row per (observation, openly licensed photo). All-rights-reserved photos are
-- excluded (Phase 1 decision 6). Carries the photo's real dimensions (for mosaic layouts that
-- keep the aspect ratio), medium/large URLs, credit and the taxonomic path of the observation.
-- photo_rank_in_species applies the "best photo" rule documented in dim_taxon_node.
with ph as (
    select p.*, o.quality_grade = 'research' as is_research_grade, o.faves_count,
           o.num_identification_agreements, o.observed_on, o.taxon_id
    from {{ ref('stg_photos') }} p
    join {{ ref('stg_observations') }} o using (observation_id)
    where p.is_open_license
)
select
    ph.photo_id,
    ph.observation_id,
    ph.position,
    ph.license_code,
    ph.attribution,
    replace(ph.url_template, '{size}', 'medium')  as url_medium,
    replace(ph.url_template, '{size}', 'large')   as url_large,
    ph.original_width,
    ph.original_height,
    round(ph.original_width::numeric / nullif(ph.original_height, 0), 4) as aspect_ratio,
    ph.is_research_grade,
    ph.faves_count,
    ph.num_identification_agreements,
    ph.observed_on,
    ph.taxon_id,
    l.kingdom_id, l.kingdom_name, l.phylum_id, l.phylum_name, l.class_id, l.class_name,
    l.order_id, l.order_name, l.family_id, l.family_name, l.genus_id, l.genus_name,
    l.species_id, l.species_name,
    row_number() over (
        partition by l.species_id
        order by ph.is_research_grade desc, ph.faves_count desc nulls last,
                 ph.num_identification_agreements desc nulls last,
                 ph.original_width::bigint * ph.original_height desc nulls last, ph.photo_id
    ) as photo_rank_in_species,
    -- same rule over all photos: the n-th best photo of any node = its n-th lowest global rank
    row_number() over (
        order by ph.is_research_grade desc, ph.faves_count desc nulls last,
                 ph.num_identification_agreements desc nulls last,
                 ph.original_width::bigint * ph.original_height desc nulls last, ph.photo_id, ph.observation_id
    ) as photo_rank_global
from ph
left join {{ ref('int_taxon_lineage') }} l using (taxon_id)
