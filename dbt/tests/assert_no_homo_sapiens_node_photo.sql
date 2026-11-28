-- No group photo of dim_taxon_node may come from an observation of Homo sapiens
-- (people at concerts, selfies, ... are not biodiversity photos).
select n.node_key, n.best_photo_id
from {{ ref('dim_taxon_node') }} n
join {{ ref('fact_photos') }} p on p.photo_id = n.best_photo_id and p.observation_id = n.best_photo_observation_id
where p.species_id = {{ var('homo_sapiens_taxon_id') }}
   or p.taxon_id = {{ var('homo_sapiens_taxon_id') }}
