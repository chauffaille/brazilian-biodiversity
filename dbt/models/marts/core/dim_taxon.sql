{{ config(indexes=[{'columns': ['taxon_key'], 'unique': True},
                   {'columns': ['taxon_id'], 'unique': True},
                   {'columns': ['family_id']}, {'columns': ['iconic_taxon_name']}]) }}
-- Type-1 (current) taxon dimension: the current row of snap_taxa, plus lineage and
-- Brazil-specific conservation status. Every version is kept in dim_taxon_history.
with cur as (
    select * from {{ ref('snap_taxa') }} where dbt_valid_to is null
),
br_status as (   -- most severe Brazilian (national or state level) status, if any
    select distinct on (cs.taxon_id)
        cs.taxon_id, cs.status as brazil_status, cs.authority as brazil_status_authority
    from {{ ref('stg_conservation_statuses') }} cs
    join {{ ref('stg_places') }} p on p.place_id = cs.place_id
    where p.place_id = {{ var('brazil_place_id') }}
       or {{ var('brazil_place_id') }} = any(p.ancestor_place_ids)
    order by cs.taxon_id, cs.iucn desc nulls last, cs.conservation_status_id
)
select
    {{ dbt_utils.generate_surrogate_key(['cur.taxon_id']) }} as taxon_key,
    cur.taxon_id,
    cur.scientific_name,
    cur.common_name_pt_br,
    cur.common_name_en,
    cur.rank,
    cur.rank_level,
    cur.rank in ('species', 'hybrid', 'subspecies', 'variety', 'form') as is_species_or_below,
    cur.parent_id,
    cur.iconic_taxon_name,
    l.kingdom_name, l.phylum_name, l.class_name, l.order_name,
    l.family_id, l.family_name, l.genus_id, l.genus_name, l.species_id, l.species_name,
    cur.is_active,
    cur.is_extinct,
    cur.iucn_status,
    coalesce(cur.iucn_status in ('VU', 'EN', 'CR', 'EW', 'EX'), false) as is_threatened_iucn,
    bs.brazil_status,
    bs.brazil_status_authority,
    cur.establishment_means_brazil,
    cur.wikipedia_url,
    cur.global_observations_count,
    cur.is_enriched,
    cur.is_stub,
    cur.dbt_valid_from as version_valid_from
from cur
left join {{ ref('int_taxon_lineage') }} l using (taxon_id)
left join br_status bs using (taxon_id)
