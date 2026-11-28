import { notFound, redirect } from "next/navigation";
import type { Metadata } from "next";
import LevelView from "@/components/LevelView";
import { getChildren, getLineage, getNode, isRank } from "@/lib/taxa";
import { displayName } from "@/lib/types";

export const dynamic = "force-dynamic";

type Params = Promise<{ rank: string; id: string }>;
type Search = Promise<{ especie?: string }>;

async function load(params: Params) {
  const { rank, id } = await params;
  if (!isRank(rank) || !/^\d+$/.test(id)) return null;
  return getNode(rank, Number(id));
}

export async function generateMetadata({ params }: { params: Params }): Promise<Metadata> {
  const node = await load(params);
  return { title: node ? `${displayName(node)} · Brazilian Biodiversity` : "Brazilian Biodiversity" };
}

export default async function TaxonPage({ params, searchParams }: { params: Params; searchParams: Search }) {
  const node = await load(params);
  if (!node) notFound();

  // A species is not a level of its own: open its parent with the photo popup.
  if (node.rank === "species") {
    const lineage = await getLineage(node.node_key);
    const parent = lineage.length >= 2 ? lineage[lineage.length - 2] : null;
    redirect(parent ? `/taxon/${parent.rank}/${parent.taxon_id}?especie=${node.taxon_id}` : "/");
  }

  const [children, lineage, sp] = await Promise.all([getChildren(node.node_key), getLineage(node.node_key), searchParams]);
  const especie = sp.especie && /^\d+$/.test(sp.especie) ? Number(sp.especie) : undefined;

  return <LevelView node={node} lineage={lineage} nodes={children} initialSpeciesId={especie} />;
}
