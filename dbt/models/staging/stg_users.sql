select
    user_id,
    login,
    name,
    orcid,
    user_created_at,
    observations_count  as global_observations_count,
    identifications_count as global_identifications_count,
    species_count       as global_species_count,
    coalesce(is_suspended, false) as is_suspended,
    coalesce(is_spam, false) as is_spam,
    is_stub,
    etl_updated_at
from {{ source('silver', 'users') }}
