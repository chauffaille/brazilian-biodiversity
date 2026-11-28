{{ config(
    materialized='incremental',
    unique_key='observation_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns',
    post_hook="delete from {{ this }} where observation_id in (select observation_id from {{ source('silver', 'observations') }} where is_deleted_in_source)",
    indexes=[{'columns': ['observation_id'], 'unique': True},
             {'columns': ['taxon_key']}, {'columns': ['observer_key']},
             {'columns': ['location_key']}, {'columns': ['observed_date_key']},
             {'columns': ['quality_grade_key']}, {'columns': ['last_change_at']}]
) }}
-- Grain: one row per observation. Incremental: observations whose row or any child
-- (identifications, photos, places) changed in Silver since the last build, minus a look-back
-- window, are re-computed and MERGEd on observation_id.
with changed as (
    select observation_id, last_change_at
    from {{ ref('int_observation_changes') }}
    {% if is_incremental() %}
    where last_change_at > (
        select coalesce(max(last_change_at), '-infinity'::timestamptz)
               - interval '{{ var("incremental_lookback_hours") }} hours'
        from {{ this }})
    {% endif %}
)
select
    o.observation_id,
    {{ dbt_utils.generate_surrogate_key(['o.taxon_id']) }}                 as taxon_key,
    o.taxon_id,
    o.community_taxon_id,
    {{ dbt_utils.generate_surrogate_key(['o.user_id']) }}                  as observer_key,
    o.user_id,
    {{ dbt_utils.generate_surrogate_key(['ap.state_place_id', 'ap.municipality_place_id']) }} as location_key,
    ap.state_place_id,
    ap.municipality_place_id,
    o.quality_grade                                                        as quality_grade_key,
    to_char(o.observed_on, 'YYYYMMDD')::int                                as observed_date_key,
    to_char(o.created_date_utc, 'YYYYMMDD')::int                           as created_date_key,
    o.observed_on,
    o.observed_at,
    o.created_at,
    -- public location only: for obscured observations this is a randomised point (~30 km)
    o.latitude,
    o.longitude,
    o.public_positional_accuracy_m,
    o.is_obscured,
    o.geoprivacy,
    o.taxon_geoprivacy,
    o.is_captive,
    o.quality_grade = 'research'                                           as is_research_grade,
    o.license_code                                                         as observation_license_code,
    o.identifications_count,
    o.num_identification_agreements,
    o.num_identification_disagreements,
    o.comments_count,
    o.faves_count,
    m.photo_count,
    m.open_license_photo_count,
    m.sound_count,
    m.cover_photo_url,
    m.cover_photo_license,
    m.cover_photo_attribution,
    case when o.observed_on is not null
         then o.created_date_utc - o.observed_on end                       as days_to_upload,
    o.owners_identification_from_vision,
    o.uri,
    o.source_updated_at,
    c.last_change_at
from changed c
join {{ ref('stg_observations') }} o using (observation_id)
left join {{ ref('int_observation_admin_places') }} ap using (observation_id)
left join {{ ref('int_observation_media') }} m using (observation_id)
