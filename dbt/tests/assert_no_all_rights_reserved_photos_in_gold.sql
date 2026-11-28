-- Phase 1 decision 6: photos without a licence (all rights reserved) never reach Gold outputs.
select observation_id, cover_photo_url from {{ ref('fact_observations') }}
where cover_photo_url is not null and cover_photo_license is null
union all
select cover_photo_observation_id, cover_photo_url from {{ ref('agg_species_observations') }}
where cover_photo_url is not null and cover_photo_license is null
