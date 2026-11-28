// Shared types and labels (safe to import from client components: no DB code here).

export const RANKS = ["kingdom", "phylum", "class", "order", "family", "genus", "species"] as const;
export type Rank = (typeof RANKS)[number];

export const RANK_LABEL: Record<Rank, { one: string; many: string }> = {
  kingdom: { one: "Reino", many: "Reinos" },
  phylum: { one: "Filo", many: "Filos" },
  class: { one: "Classe", many: "Classes" },
  order: { one: "Ordem", many: "Ordens" },
  family: { one: "Família", many: "Famílias" },
  genus: { one: "Gênero", many: "Gêneros" },
  species: { one: "Espécie", many: "Espécies" },
};

/** One row of gold.dim_taxon_node (+ the effective parent key). */
export type TaxonNode = {
  node_key: string;
  taxon_id: number;
  rank: Rank;
  rank_order: number;
  scientific_name: string;
  common_name_pt_br: string | null;
  parent_key: string | null;
  kingdom_name: string | null;
  phylum_name: string | null;
  class_name: string | null;
  order_name: string | null;
  family_name: string | null;
  genus_name: string | null;
  observations: number;
  species: number;
  photos: number;
  best_photo_url_medium: string | null;
  best_photo_url_large: string | null;
  best_photo_aspect_ratio: number | null;
  best_photo_license: string | null;
  best_photo_attribution: string | null;
  iucn_status: string | null;
  establishment_means_brazil: string | null;
};

export type TaxonDetail = TaxonNode & {
  common_name_en: string | null;
  wikipedia_url: string | null;
};

export type LineageItem = {
  node_key: string;
  taxon_id: number;
  rank: Rank;
  rank_order: number;
  scientific_name: string;
  common_name_pt_br: string | null;
};

/** One photo of gold.fact_photos with observation context. */
export type SpeciesPhoto = {
  photo_id: number;
  observation_id: number;
  url_medium: string;
  url_large: string;
  original_width: number | null;
  original_height: number | null;
  license_code: string;
  attribution: string;
  observed_on: string | null;
  is_research_grade: boolean;
  faves_count: number | null;
  uri: string | null;
  state_name: string | null;
  state_code: string | null;
  municipality_name: string | null;
  observer_login: string | null;
  observer_name: string | null;
};

export type SpeciesPhotosPage = { total: number; photos: SpeciesPhoto[] };

export function displayName(n: { common_name_pt_br: string | null; scientific_name: string }) {
  return n.common_name_pt_br?.trim() || n.scientific_name;
}

export function nodeHref(n: { rank: Rank; taxon_id: number }) {
  return `/taxon/${n.rank}/${n.taxon_id}`;
}

const IUCN: Record<string, { code: string; label: string }> = {
  LC: { code: "LC", label: "Pouco preocupante" },
  NT: { code: "NT", label: "Quase ameaçada" },
  VU: { code: "VU", label: "Vulnerável" },
  EN: { code: "EN", label: "Em perigo" },
  CR: { code: "CR", label: "Criticamente em perigo" },
  EW: { code: "EW", label: "Extinta na natureza" },
  EX: { code: "EX", label: "Extinta" },
  DD: { code: "DD", label: "Dados insuficientes" },
  NE: { code: "NE", label: "Não avaliada" },
  "LEAST CONCERN": { code: "LC", label: "Pouco preocupante" },
  "NEAR THREATENED": { code: "NT", label: "Quase ameaçada" },
  VULNERABLE: { code: "VU", label: "Vulnerável" },
  ENDANGERED: { code: "EN", label: "Em perigo" },
  "CRITICALLY ENDANGERED": { code: "CR", label: "Criticamente em perigo" },
  "DATA DEFICIENT": { code: "DD", label: "Dados insuficientes" },
};

export function iucnInfo(status: string | null) {
  if (!status) return null;
  const hit = IUCN[status.trim().toUpperCase()];
  const info = hit ?? { code: status.toUpperCase(), label: status };
  return { ...info, threatened: ["VU", "EN", "CR", "EW", "EX"].includes(info.code) };
}

export function establishmentLabel(v: string | null) {
  if (!v) return null;
  const m: Record<string, string> = { native: "Nativa", endemic: "Endêmica", introduced: "Introduzida" };
  return m[v.toLowerCase()] ?? v;
}

export const fmt = new Intl.NumberFormat("pt-BR");

export function formatDate(d: string | null) {
  if (!d) return null;
  const [y, m, day] = d.split("-");
  return day && m && y ? `${day}/${m}/${y}` : d;
}
