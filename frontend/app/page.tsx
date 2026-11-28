import LevelView from "@/components/LevelView";
import { getChildren } from "@/lib/taxa";

// Reads the warehouse on each request (no DB access at build time).
export const dynamic = "force-dynamic";

export default async function Home() {
  const kingdoms = await getChildren(null);
  return <LevelView node={null} lineage={[]} nodes={kingdoms} />;
}
