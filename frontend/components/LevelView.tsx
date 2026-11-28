import Link from "next/link";
import { displayName, fmt, nodeHref, RANK_LABEL, type LineageItem, type Rank, type TaxonDetail, type TaxonNode } from "@/lib/types";
import Mosaic from "./Mosaic";

/** Most frequent rank among the children (ranks can be skipped for a few taxa). */
function childRank(nodes: TaxonNode[]): Rank | null {
  const counts = new Map<Rank, number>();
  for (const n of nodes) counts.set(n.rank, (counts.get(n.rank) ?? 0) + 1);
  let best: Rank | null = null;
  for (const [r, c] of counts) if (!best || c > (counts.get(best) ?? 0)) best = r;
  return best;
}

export default function LevelView({
  node,
  lineage,
  nodes,
  initialSpeciesId,
}: {
  node: TaxonDetail | null;
  lineage: LineageItem[];
  nodes: TaxonNode[];
  initialSpeciesId?: number;
}) {
  const rank = childRank(nodes) ?? "kingdom";
  const totalObs = node ? node.observations : nodes.reduce((s, n) => s + n.observations, 0);
  const totalSpecies = node ? node.species : nodes.reduce((s, n) => s + n.species, 0);
  const parent = lineage.length >= 2 ? lineage[lineage.length - 2] : null;

  return (
    <main className="page">
      <nav className="crumbs" aria-label="Caminho">
        <Link href="/">Início</Link>
        {lineage.map((l, i) => (
          <span key={l.node_key}>
            <span className="sep">›</span>
            {i === lineage.length - 1 ? (
              <span aria-current="page">{displayName(l)}</span>
            ) : (
              <Link href={nodeHref(l)}>{displayName(l)}</Link>
            )}
          </span>
        ))}
      </nav>

      <section className={node ? "hero" : "hero hero-compact"}>
        {node && <h1>{displayName(node)}</h1>}
        {node && displayName(node) !== node.scientific_name && <p className="hero-sci">{node.scientific_name}</p>}
        <ul className="stats">
          <li>
            <strong>{fmt.format(totalObs)}</strong> registros
          </li>
          <li>
            <strong>{fmt.format(totalSpecies)}</strong> espécies
          </li>
          <li>
            <strong>{fmt.format(nodes.length)}</strong> {nodes.length === 1 ? RANK_LABEL[rank].one.toLowerCase() : RANK_LABEL[rank].many.toLowerCase()}
          </li>
          {node?.wikipedia_url && (
            <li>
              <a href={node.wikipedia_url} target="_blank" rel="noreferrer" className="ext">
                Wikipédia ↗
              </a>
            </li>
          )}
        </ul>
        {node && (
          <Link className="back" href={parent ? nodeHref(parent) : "/"}>
            ← Voltar {parent ? `para ${displayName(parent)}` : "ao início"}
          </Link>
        )}
      </section>

      {nodes.length === 0 ? (
        <p className="empty">Nenhum subgrupo com registros neste nível.</p>
      ) : (
        <Mosaic key={node?.node_key ?? "root"} nodes={nodes} lineage={lineage} initialSpeciesId={initialSpeciesId} />
      )}
    </main>
  );
}
