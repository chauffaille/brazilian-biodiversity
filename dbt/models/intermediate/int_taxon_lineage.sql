-- Major-rank lineage of every taxon (pivot of the closure table).
with anc as (
    select ta.taxon_id, a.rank, a.taxon_id as ancestor_id, a.scientific_name as ancestor_name
    from {{ ref('stg_taxon_ancestors') }} ta
    join {{ ref('stg_taxa') }} a on a.taxon_id = ta.ancestor_taxon_id
    where a.rank in ('kingdom', 'phylum', 'class', 'order', 'family', 'genus', 'species')
)
select
    taxon_id,
    max(ancestor_id)   filter (where rank = 'kingdom') as kingdom_id,
    max(ancestor_name) filter (where rank = 'kingdom') as kingdom_name,
    max(ancestor_id)   filter (where rank = 'phylum')  as phylum_id,
    max(ancestor_name) filter (where rank = 'phylum')  as phylum_name,
    max(ancestor_id)   filter (where rank = 'class')   as class_id,
    max(ancestor_name) filter (where rank = 'class')   as class_name,
    max(ancestor_id)   filter (where rank = 'order')   as order_id,
    max(ancestor_name) filter (where rank = 'order')   as order_name,
    max(ancestor_id)   filter (where rank = 'family')  as family_id,
    max(ancestor_name) filter (where rank = 'family')  as family_name,
    max(ancestor_id)   filter (where rank = 'genus')   as genus_id,
    max(ancestor_name) filter (where rank = 'genus')   as genus_name,
    max(ancestor_id)   filter (where rank = 'species') as species_id,
    max(ancestor_name) filter (where rank = 'species') as species_name
from anc
group by taxon_id
