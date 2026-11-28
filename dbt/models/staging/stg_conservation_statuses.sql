select
    conservation_status_id,
    taxon_id,
    place_id,
    status,
    iucn,
    authority,
    geoprivacy
from {{ source('silver', 'taxon_conservation_statuses') }}
