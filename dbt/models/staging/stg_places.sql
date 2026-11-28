select
    place_id,
    name,
    display_name,
    place_type,
    admin_level,
    ancestor_place_ids,
    parent_place_id,
    bbox_min_lat, bbox_min_lon, bbox_max_lat, bbox_max_lon,
    coalesce(is_brazil_admin, false) as is_brazil_admin,
    is_stub,
    etl_updated_at
from {{ source('silver', 'places') }}
