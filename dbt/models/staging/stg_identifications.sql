select
    identification_id,
    observation_id,
    user_id,
    taxon_id,
    previous_observation_taxon_id,
    category,
    is_current,
    coalesce(is_own_observation, false) as is_own_observation,
    coalesce(is_disagreement, false)    as is_disagreement,
    coalesce(is_vision, false)          as is_vision,
    coalesce(is_hidden, false)          as is_hidden,
    created_at,
    etl_updated_at
from {{ source('silver', 'identifications') }}
