{{ config(indexes=[{'columns': ['observer_key'], 'unique': True},
                   {'columns': ['user_id'], 'unique': True}]) }}
-- Observers and identifiers. Logins and names are public on iNaturalist; Power BI should show
-- logins or aggregates only.
with obs as (
    select user_id,
           count(*)                                           as brazil_observations,
           count(*) filter (where quality_grade = 'research') as brazil_research_observations,
           min(observed_on)                                   as first_observed_on,
           max(observed_on)                                   as last_observed_on
    from {{ ref('stg_observations') }}
    group by user_id
),
ids as (
    select user_id,
           count(*)                                        as brazil_identifications,
           count(*) filter (where not is_own_observation)  as brazil_identifications_for_others
    from {{ ref('stg_identifications') }}
    group by user_id
)
select
    {{ dbt_utils.generate_surrogate_key(['u.user_id']) }} as observer_key,
    u.user_id,
    u.login,
    u.name,
    u.orcid is not null                                as has_orcid,
    u.user_created_at,
    u.global_observations_count,
    u.global_species_count,
    u.global_identifications_count,
    coalesce(obs.brazil_observations, 0)               as brazil_observations,
    coalesce(obs.brazil_research_observations, 0)      as brazil_research_observations,
    coalesce(ids.brazil_identifications, 0)            as brazil_identifications,
    coalesce(ids.brazil_identifications_for_others, 0) as brazil_identifications_for_others,
    obs.first_observed_on,
    obs.last_observed_on,
    u.is_suspended,
    u.is_stub
from {{ ref('stg_users') }} u
left join obs using (user_id)
left join ids using (user_id)
