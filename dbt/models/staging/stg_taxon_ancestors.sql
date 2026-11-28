select taxon_id, ancestor_taxon_id, depth
from {{ source('silver', 'taxon_ancestors') }}
