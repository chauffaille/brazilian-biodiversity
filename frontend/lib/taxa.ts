// Data access over the Gold layer. Server-side only (imports the pg pool).
//
// gold.dim_taxon_node is the tree: one row per node (kingdom ... species) with observations,
// its parent (parent_node_key), counts and the best photo. gold.fact_photos holds every openly
// licensed photo with the taxonomic path of its observation.
//
// parent_node_key is built from the direct parent rank (e.g. 'class:' || class_id). When a taxon
// has no taxon at that rank in iNaturalist, the key is NULL. "Effective parent" below falls back
// to the nearest ancestor that exists in the tree (matched by the path names), so such nodes
// still appear under the right branch instead of at the root.
import { query } from "./db";
import { RANKS, type LineageItem, type Rank, type SpeciesPhotosPage, type TaxonDetail, type TaxonNode } from "./types";

const NODES_CTE = `
nodes as (
  select n.*,
         coalesce(n.parent_node_key, (
           select p.node_key
           from gold.dim_taxon_node p
           where p.rank_order < n.rank_order
             and p.kingdom_name is not distinct from n.kingdom_name
             and p.scientific_name = case p.rank
                   when 'kingdom' then n.kingdom_name when 'phylum' then n.phylum_name
                   when 'class'   then n.class_name   when 'order'  then n.order_name
                   when 'family'  then n.family_name  when 'genus'  then n.genus_name end
           order by p.rank_order desc
           limit 1)) as parent_key
  from gold.dim_taxon_node n
)`;

const NODE_COLS = `
  node_key, taxon_id, rank, rank_order, scientific_name, common_name_pt_br, parent_key,
  kingdom_name, phylum_name, class_name, order_name, family_name, genus_name,
  observations, species, photos,
  best_photo_url_medium, best_photo_url_large, best_photo_aspect_ratio,
  best_photo_license, best_photo_attribution, iucn_status, establishment_means_brazil`;

export function isRank(v: string): v is Rank {
  return (RANKS as readonly string[]).includes(v);
}

/** Children of a node; parentKey = null returns the first level (kingdoms). */
export async function getChildren(parentKey: string | null): Promise<TaxonNode[]> {
  const where = parentKey === null ? "parent_key is null" : "parent_key = $1";
  return query<TaxonNode>(
    `with ${NODES_CTE}
     select ${NODE_COLS} from nodes
     where ${where}
     order by observations desc, scientific_name`,
    parentKey === null ? [] : [parentKey],
  );
}

export async function getNode(rank: Rank, taxonId: number): Promise<TaxonDetail | null> {
  const rows = await query<TaxonDetail>(
    `with ${NODES_CTE}
     select ${NODE_COLS.split(",").map((c) => "n." + c.trim()).join(", ")},
            t.common_name_en, t.wikipedia_url
     from nodes n
     left join gold.dim_taxon t on t.taxon_id = n.taxon_id
     where n.node_key = $1`,
    [`${rank}:${taxonId}`],
  );
  return rows[0] ?? null;
}

/** Path from the kingdom down to the node itself (inclusive). */
export async function getLineage(nodeKey: string): Promise<LineageItem[]> {
  return query<LineageItem>(
    `with recursive ${NODES_CTE},
     chain as (
       select node_key, parent_key, taxon_id, rank, rank_order, scientific_name, common_name_pt_br, 0 as depth
       from nodes where node_key = $1
       union all
       select n.node_key, n.parent_key, n.taxon_id, n.rank, n.rank_order, n.scientific_name,
              n.common_name_pt_br, c.depth + 1
       from nodes n join chain c on n.node_key = c.parent_key
       where c.depth < 10
     )
     select node_key, taxon_id, rank, rank_order, scientific_name, common_name_pt_br
     from chain order by rank_order`,
    [nodeKey],
  );
}

/** Photos of one species, best first (photo_rank_in_species = the Gold best-photo rule). */
export async function getSpeciesPhotos(speciesId: number, limit: number, offset: number): Promise<SpeciesPhotosPage> {
  const [count] = await query<{ total: number }>(
    `select count(*) as total from gold.fact_photos where species_id = $1`,
    [speciesId],
  );
  const photos = await query<SpeciesPhotosPage["photos"][number]>(
    `select p.photo_id, p.observation_id, p.url_medium, p.url_large,
            p.original_width, p.original_height, p.license_code, p.attribution,
            p.observed_on, p.is_research_grade, p.faves_count,
            o.uri, l.state_name, l.state_code, l.municipality_name,
            ob.login as observer_login, ob.name as observer_name
     from gold.fact_photos p
     left join gold.fact_observations o on o.observation_id = p.observation_id
     left join gold.dim_location l on l.location_key = o.location_key
     left join gold.dim_observer ob on ob.observer_key = o.observer_key
     where p.species_id = $1
     order by p.photo_rank_in_species
     limit $2 offset $3`,
    [speciesId, limit, offset],
  );
  return { total: count?.total ?? 0, photos };
}
