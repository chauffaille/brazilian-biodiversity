{{ config(
    materialized='incremental',
    unique_key='observation_id',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    post_hook="delete from {{ this }} where observation_id in (select observation_id from {{ source('silver', 'observations') }} where is_deleted_in_source)",
    indexes=[{'columns': ['identification_id'], 'unique': True},
             {'columns': ['observation_id']}, {'columns': ['taxon_key']},
             {'columns': ['identifier_key']}, {'columns': ['created_date_key']}]
) }}
-- Grain: one row per identification. Incremental with delete+insert on observation_id: all
-- identifications of a changed observation are replaced, so identifications deleted in Silver
-- also disappear here.
with changed as (
    select observation_id, last_change_at
    from {{ ref('int_observation_changes') }}
    {% if is_incremental() %}
    where last_change_at > (
        select coalesce(max(observation_last_change_at), '-infinity'::timestamptz)
               - interval '{{ var("incremental_lookback_hours") }} hours'
        from {{ this }})
    {% endif %}
),
ranked as (
    select i.*,
           row_number() over (partition by i.observation_id order by i.created_at, i.identification_id) as sequence_in_observation
    from {{ ref('stg_identifications') }} i
    join changed using (observation_id)
)
select
    r.identification_id,
    r.observation_id,
    {{ dbt_utils.generate_surrogate_key(['r.taxon_id']) }}   as taxon_key,
    r.taxon_id,
    {{ dbt_utils.generate_surrogate_key(['r.user_id']) }}    as identifier_key,
    r.user_id                                                as identifier_user_id,
    to_char((r.created_at at time zone 'UTC')::date, 'YYYYMMDD')::int as created_date_key,
    r.created_at,
    r.category,
    r.is_current,
    r.is_own_observation,
    r.is_disagreement,
    r.is_vision,
    r.is_hidden,
    r.sequence_in_observation,
    o.taxon_id                                               as observation_taxon_id,
    r.taxon_id = o.taxon_id                                  as matches_observation_taxon,
    round(extract(epoch from (r.created_at - o.created_at)) / 3600.0, 2) as hours_after_observation_created,
    c.last_change_at                                         as observation_last_change_at
from ranked r
join {{ ref('stg_observations') }} o using (observation_id)
join changed c using (observation_id)
