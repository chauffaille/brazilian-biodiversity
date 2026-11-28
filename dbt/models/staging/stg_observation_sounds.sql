select observation_id, sound_id, etl_updated_at
from {{ source('silver', 'observation_sounds') }}
