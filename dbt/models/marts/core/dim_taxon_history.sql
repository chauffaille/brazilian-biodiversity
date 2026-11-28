{{ config(indexes=[{'columns': ['taxon_version_key'], 'unique': True}, {'columns': ['taxon_id']}]) }}
-- SCD2: every version of a taxon's taxonomic / conservation attributes (from snap_taxa).
select
    dbt_scd_id                         as taxon_version_key,
    {{ dbt_utils.generate_surrogate_key(['taxon_id']) }} as taxon_key,
    taxon_id,
    scientific_name, rank, rank_level, parent_id, ancestry, iconic_taxon_name,
    common_name_pt_br, is_active, is_extinct, iucn_status, establishment_means_brazil, is_stub,
    dbt_valid_from                     as valid_from,
    dbt_valid_to                       as valid_to,
    dbt_valid_to is null               as is_current
from {{ ref('snap_taxa') }}
