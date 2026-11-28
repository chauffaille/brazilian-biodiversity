import { NextResponse } from "next/server";
import { getSpeciesPhotos } from "@/lib/taxa";

export const dynamic = "force-dynamic";

export async function GET(req: Request, { params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  if (!/^\d+$/.test(id)) return NextResponse.json({ error: "invalid species id" }, { status: 400 });

  const url = new URL(req.url);
  const limit = Math.min(Math.max(Number(url.searchParams.get("limit")) || 48, 1), 200);
  const offset = Math.max(Number(url.searchParams.get("offset")) || 0, 0);

  try {
    const page = await getSpeciesPhotos(Number(id), limit, offset);
    return NextResponse.json(page);
  } catch (e) {
    console.error("species photos query failed", e);
    return NextResponse.json({ error: "database error" }, { status: 500 });
  }
}
