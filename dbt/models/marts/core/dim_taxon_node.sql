{{ config(indexes=[{'columns': ['node_key'], 'unique': True}, {'columns': ['rank', 'parent_node_key']}]) }}
-- Grain: one row per taxonomic node (kingdom, phylum, class, order, family, genus, species) that
-- has at least one live observation. Path columns hold the scientific names of the node and its
-- ancestors (deeper ranks are NULL), so a filter on e.g. phylum_name selects that phylum's subtree.
--
-- Best photo of a node (deterministic):
--   0. a manual choice in seed curated_node_photos (node_key -> photo_id) wins;
--   1. otherwise the most observed species of the node (research-grade, wild, not Homo sapiens),
--      and that species' best photo, by the photo rule: research grade > most faves > most agreeing
--      identifications > largest resolution > lowest photo_id;
--   2. if the node has no such photo: the best open photo of the node by the same rule (not Homo sapiens).
with obs as (
    select o.observation_id, l.*
    from {{ ref('stg_observations') }} o
    join {{ ref('int_taxon_lineage') }} l on l.taxon_id = o.taxon_id
),
obs_nodes as (
    select o.observation_id, r.rank, r.rank_order, r.node_id
    from obs o
    cross join lateral (values ('kingdom', 1, o.kingdom_id), ('phylum', 2, o.phylum_id),
                               ('class', 3, o.class_id), ('order', 4, o.order_id),
                               ('family', 5, o.family_id), ('genus', 6, o.genus_id),
                               ('species', 7, o.species_id)) as r(rank, rank_order, node_id)
    where r.node_id is not null
),
counts as (
    select n.rank, n.rank_order, n.node_id, count(distinct n.observation_id) as observations,
           count(distinct o.species_id) as species
    from obs_nodes n
    join obs o using (observation_id)
    group by 1, 2, 3
),
all_photos as (   -- every open photo of the node (for the photo count and as last-resort fallback)
    select n.rank, n.node_id, p.*,
           row_number() over (
               partition by n.rank, n.node_id
               order by p.is_research_grade desc, p.faves_count desc nulls last,
                        p.num_identification_agreements desc nulls last,
                        p.original_width::bigint * p.original_height desc nulls last,
                        p.photo_id) as rn,
           count(*) over (partition by n.rank, n.node_id) as n_photos
    from obs_nodes n
    join {{ ref('fact_photos') }} p using (observation_id)
    where coalesce(p.species_id, -1) <> {{ var('homo_sapiens_taxon_id') }}
),
-- Eligible photos: research grade, identified to species, wild (not captive), not Homo sapiens.
eligible as (
    select p.*
    from {{ ref('fact_photos') }} p
    join {{ ref('stg_observations') }} o using (observation_id)
    where p.is_research_grade and p.species_id is not null and not o.is_captive
      and p.species_id <> {{ var('homo_sapiens_taxon_id') }}
),
species_best as (  -- best eligible photo of each species (photo_rank_in_species applies the rule)
    select distinct on (species_id) *
    from eligible
    order by species_id, photo_rank_in_species
),
node_species as (  -- research-grade observations of each species inside each node
    select n.rank, n.node_id, e.species_id, count(distinct e.observation_id) as n_obs
    from obs_nodes n
    join eligible e using (observation_id)
    group by 1, 2, 3
),
auto_pick as (     -- most observed species of the node, then its best photo
    select distinct on (ns.rank, ns.node_id) ns.rank, ns.node_id, sb.photo_id, sb.observation_id
    from node_species ns
    join species_best sb using (species_id)
    order by ns.rank, ns.node_id, ns.n_obs desc, ns.species_id
),
curated as (       -- manual override (seed): only if the photo is still open and in Gold
    select split_part(c.node_key, ':', 1) as rank, split_part(c.node_key, ':', 2)::bigint as node_id,
           p.photo_id, p.observation_id
    from {{ ref('curated_node_photos') }} c
    join {{ ref('fact_photos') }} p on p.photo_id = c.photo_id
),
chosen as (
    select c.rank, c.node_id,
           coalesce(cu.photo_id, ap.photo_id, fb.photo_id) as photo_id,
           coalesce(cu.observation_id, ap.observation_id, fb.observation_id) as observation_id,
           case when cu.photo_id is not null then 'curated' when ap.photo_id is not null then 'auto'
                when fb.photo_id is not null then 'fallback' end as best_photo_source
    from counts c
    left join curated cu on cu.rank = c.rank and cu.node_id = c.node_id
    left join auto_pick ap on ap.rank = c.rank and ap.node_id = c.node_id
    left join all_photos fb on fb.rank = c.rank and fb.node_id = c.node_id and fb.rn = 1
),
photos as (
    select ch.rank, ch.node_id, ch.best_photo_source, p.*, np.n_photos, 1 as rn
    from chosen ch
    join {{ ref('fact_photos') }} p on p.photo_id = ch.photo_id and p.observation_id = ch.observation_id
    left join (select distinct rank, node_id, n_photos from all_photos) np
           on np.rank = ch.rank and np.node_id = ch.node_id
)
select
    c.rank || ':' || c.node_id                                          as node_key,
    c.node_id                                                           as taxon_id,
    c.rank,
    c.rank_order,
    case c.rank when 'kingdom' then 'Reino' when 'phylum' then 'Filo' when 'class' then 'Classe'
                when 'order' then 'Ordem' when 'family' then 'Família' when 'genus' then 'Gênero'
                else 'Espécie' end                                      as rank_label_pt,
    t.scientific_name,
    t.common_name_pt_br,
    case c.rank_order
        when 1 then null
        when 2 then 'kingdom:' || nl.kingdom_id
        when 3 then 'phylum:' || nl.phylum_id
        when 4 then 'class:' || nl.class_id
        when 5 then 'order:' || nl.order_id
        when 6 then 'family:' || nl.family_id
        else 'genus:' || nl.genus_id end                                as parent_node_key,
    nl.kingdom_name,
    case when c.rank_order >= 2 then nl.phylum_name end                 as phylum_name,
    case when c.rank_order >= 3 then nl.class_name end                  as class_name,
    case when c.rank_order >= 4 then nl.order_name end                  as order_name,
    case when c.rank_order >= 5 then nl.family_name end                 as family_name,
    case when c.rank_order >= 6 then nl.genus_name end                  as genus_name,
    case when c.rank_order >= 7 then nl.species_name end                as species_name,
    c.observations,
    c.species,
    coalesce(p.n_photos, 0)                                             as photos,
    p.photo_id                                                          as best_photo_id,
    p.observation_id                                                    as best_photo_observation_id,
    p.url_medium                                                        as best_photo_url_medium,
    p.url_large                                                         as best_photo_url_large,
    p.original_width                                                    as best_photo_width,
    p.original_height                                                   as best_photo_height,
    p.aspect_ratio                                                      as best_photo_aspect_ratio,
    p.license_code                                                      as best_photo_license,
    p.attribution                                                       as best_photo_attribution,
    p.best_photo_source,
    t.iucn_status,
    t.establishment_means_brazil
from counts c
join {{ ref('stg_taxa') }} t on t.taxon_id = c.node_id
left join {{ ref('int_taxon_lineage') }} nl on nl.taxon_id = c.node_id
left join photos p on p.rank = c.rank and p.node_id = c.node_id and p.rn = 1
