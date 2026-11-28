select observation_id, place_id, etl_updated_at
from {{ source('silver', 'observation_places') }}
