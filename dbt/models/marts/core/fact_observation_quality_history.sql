{{ config(indexes=[{'columns': ['observation_id']}, {'columns': ['valid_from']}]) }}
-- Grain: one row per recorded version of an observation's quality grade / taxon (from the
-- snap_observation_quality snapshot). History starts at the first dbt run: Silver keeps only
-- the latest version, so earlier transitions are unknown.
select
    dbt_scd_id                                  as quality_version_key,
    observation_id,
    quality_grade                               as quality_grade_key,
    taxon_id,
    {{ dbt_utils.generate_surrogate_key(['taxon_id']) }} as taxon_key,
    community_taxon_id,
    dbt_valid_from                              as valid_from,
    dbt_valid_to                                as valid_to,
    dbt_valid_to is null                        as is_current,
    lag(quality_grade) over (partition by observation_id order by dbt_valid_from) as previous_quality_grade
from {{ ref('snap_observation_quality') }}
