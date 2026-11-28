-- One row per (observation, photo) with the photo's licence and URLs.
select
    op.observation_id,
    op.photo_id,
    op.position,
    p.license_code,
    p.attribution,
    p.url_square,
    p.url_template,
    p.host,
    p.original_width,
    p.original_height,
    p.license_code is not null as is_open_license,   -- NULL licence = all rights reserved
    greatest(op.etl_updated_at, p.etl_updated_at) as etl_updated_at
from {{ source('silver', 'observation_photos') }} op
join {{ source('silver', 'photos') }} p using (photo_id)
where not coalesce(p.is_hidden, false)
