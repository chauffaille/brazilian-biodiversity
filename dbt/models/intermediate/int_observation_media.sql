-- Photo / sound counts per observation and its first openly licensed photo.
-- All-rights-reserved photos (licence NULL) are counted but never exposed (Phase 1 decision 6).
with ph as (
    select
        observation_id,
        count(*)                                   as photo_count,
        count(*) filter (where is_open_license)    as open_license_photo_count,
        max(etl_updated_at)                        as photos_etl_updated_at
    from {{ ref('stg_photos') }}
    group by observation_id
),
first_open as (
    select distinct on (observation_id)
        observation_id, photo_id, url_template, license_code, attribution
    from {{ ref('stg_photos') }}
    where is_open_license
    order by observation_id, position nulls last, photo_id
),
snd as (
    select observation_id, count(*) as sound_count, max(etl_updated_at) as sounds_etl_updated_at
    from {{ ref('stg_observation_sounds') }}
    group by observation_id
)
select
    o.observation_id,
    coalesce(ph.photo_count, 0)               as photo_count,
    coalesce(ph.open_license_photo_count, 0)  as open_license_photo_count,
    coalesce(snd.sound_count, 0)              as sound_count,
    fo.photo_id                               as cover_photo_id,
    replace(fo.url_template, '{size}', 'medium') as cover_photo_url,
    fo.license_code                           as cover_photo_license,
    fo.attribution                            as cover_photo_attribution,
    greatest(ph.photos_etl_updated_at, snd.sounds_etl_updated_at) as media_etl_updated_at
from {{ ref('stg_observations') }} o
left join ph using (observation_id)
left join first_open fo using (observation_id)
left join snd using (observation_id)
