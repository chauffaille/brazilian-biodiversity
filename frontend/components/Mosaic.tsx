"use client";

import Link from "next/link";
import { useEffect, useMemo, useState } from "react";
import { displayName, fmt, iucnInfo, nodeHref, RANK_LABEL, type LineageItem, type TaxonNode } from "@/lib/types";
import SpeciesModal from "./SpeciesModal";

type SortKey = "observations" | "species" | "name";
type Size = "lg" | "wide" | "tall" | "sm";

/** Tile size from the node's share of records at this level (log scale, like the sketch). */
function sizeFor(nodes: TaxonNode[]): Map<string, Size> {
  const out = new Map<string, Size>();
  const max = Math.max(1, ...nodes.map((n) => n.observations));
  const byObs = [...nodes].sort((a, b) => b.observations - a.observations);
  let large = 0;
  const maxLarge = nodes.length <= 4 ? nodes.length : Math.max(1, Math.round(nodes.length / 8));
  for (const n of byObs) {
    const r = Math.log1p(n.observations) / Math.log1p(max);
    let s: Size = "sm";
    if (nodes.length <= 4) s = "lg";
    else if (r >= 0.8 && large < maxLarge) s = "lg";
    else if (r >= 0.62) s = (n.best_photo_aspect_ratio ?? 1.3) < 0.9 ? "tall" : "wide";
    if (s === "lg") large++;
    out.set(n.node_key, s);
  }
  return out;
}

export default function Mosaic({
  nodes,
  lineage,
  initialSpeciesId,
}: {
  nodes: TaxonNode[];
  lineage: LineageItem[];
  initialSpeciesId?: number;
}) {
  const [sort, setSort] = useState<SortKey>("observations");
  const [filter, setFilter] = useState("");
  const [openSpecies, setOpenSpecies] = useState<TaxonNode | null>(
    () => nodes.find((n) => n.rank === "species" && n.taxon_id === initialSpeciesId) ?? null,
  );

  const sizes = useMemo(() => sizeFor(nodes), [nodes]);

  const visible = useMemo(() => {
    const q = filter.trim().toLowerCase();
    const list = q
      ? nodes.filter(
          (n) => n.scientific_name.toLowerCase().includes(q) || (n.common_name_pt_br ?? "").toLowerCase().includes(q),
        )
      : [...nodes];
    list.sort((a, b) => {
      if (sort === "name") return displayName(a).localeCompare(displayName(b), "pt-BR");
      if (sort === "species") return b.species - a.species || b.observations - a.observations;
      return b.observations - a.observations || a.scientific_name.localeCompare(b.scientific_name);
    });
    return list;
  }, [nodes, sort, filter]);

  // Keep ?especie=<id> in the URL so a species popup can be shared / reloaded.
  useEffect(() => {
    const url = new URL(window.location.href);
    if (openSpecies) url.searchParams.set("especie", String(openSpecies.taxon_id));
    else url.searchParams.delete("especie");
    window.history.replaceState(null, "", url.toString());
  }, [openSpecies]);

  const hasSpecies = nodes.some((n) => n.rank === "species");

  return (
    <>
      <div className="toolbar">
        <input
          className="search"
          type="search"
          placeholder={`Filtrar ${nodes.length} grupos…`}
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
          aria-label="Filtrar por nome"
        />
        <label className="sort">
          Ordenar
          <select value={sort} onChange={(e) => setSort(e.target.value as SortKey)}>
            <option value="observations">Mais registros</option>
            {!hasSpecies && <option value="species">Mais espécies</option>}
            <option value="name">Nome (A–Z)</option>
          </select>
        </label>
      </div>

      {visible.length === 0 ? (
        <p className="empty">Nenhum grupo encontrado para “{filter}”.</p>
      ) : (
        <ul className="mosaic">
          {visible.map((n) => (
            <Tile
              key={n.node_key}
              node={n}
              size={filter || sort === "name" ? "sm" : sizes.get(n.node_key) ?? "sm"}
              onOpenSpecies={setOpenSpecies}
            />
          ))}
        </ul>
      )}

      {openSpecies && (
        <SpeciesModal species={openSpecies} lineage={lineage} onClose={() => setOpenSpecies(null)} />
      )}
    </>
  );
}

function Tile({
  node,
  size,
  onOpenSpecies,
}: {
  node: TaxonNode;
  size: Size;
  onOpenSpecies: (n: TaxonNode) => void;
}) {
  const isSpecies = node.rank === "species";
  const name = displayName(node);
  const hasCommon = name !== node.scientific_name;
  const img = size === "sm" ? node.best_photo_url_medium : node.best_photo_url_large ?? node.best_photo_url_medium;
  const iucn = iucnInfo(node.iucn_status);

  const body = (
    <>
      {img ? (
        // Remote iNaturalist images, many sizes: plain <img> keeps it simple (no image optimizer).
        // eslint-disable-next-line @next/next/no-img-element
        <img src={img} alt={name} loading="lazy" className="tile-img" />
      ) : (
        <div className="tile-noimg" aria-hidden>
          {node.scientific_name.slice(0, 1)}
        </div>
      )}
      <div className="tile-shade" />
      <div className="tile-top">
        <span className="chip">{RANK_LABEL[node.rank].one}</span>
        {iucn?.threatened && (
          <span className={`chip iucn iucn-${iucn.code}`} title={iucn.label}>
            {iucn.code}
          </span>
        )}
      </div>
      <div className="tile-text">
        <h3 className="tile-name">{name}</h3>
        {hasCommon && <p className="tile-sci">{node.scientific_name}</p>}
        <p className="tile-stats">
          <strong>{fmt.format(node.observations)}</strong> {node.observations === 1 ? "registro" : "registros"}
          {!isSpecies && node.species > 0 && (
            <>
              {" · "}
              {fmt.format(node.species)} {node.species === 1 ? "espécie" : "espécies"}
            </>
          )}
          {isSpecies && node.photos > 0 && (
            <>
              {" · "}
              {fmt.format(node.photos)} {node.photos === 1 ? "foto" : "fotos"}
            </>
          )}
        </p>
        {node.best_photo_attribution && <p className="tile-credit">{node.best_photo_attribution}</p>}
      </div>
    </>
  );

  return (
    <li className={`tile tile-${size}`}>
      {isSpecies ? (
        <button type="button" className="tile-link" onClick={() => onOpenSpecies(node)} aria-label={`Ver fotos de ${name}`}>
          {body}
        </button>
      ) : (
        <Link href={nodeHref(node)} className="tile-link" aria-label={`Abrir ${name}`}>
          {body}
        </Link>
      )}
    </li>
  );
}
