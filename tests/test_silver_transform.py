"""Spark transformation tests on small fixtures cut from real API samples (users anonymised)."""
from __future__ import annotations

import copy
import gzip
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from processing.bronze_reader import BronzeFile, detect_drift, read_entity  # noqa: E402
from processing.transform import build_silver_frames  # noqa: E402
from loading.table_specs import SPECS  # noqa: E402

FIX = Path(__file__).parent / "fixtures"


def fixture(name: str) -> dict:
    return json.loads((FIX / f"{name}.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("bbi_tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.ansi.enabled", "false").config("spark.ui.enabled", "false")
         .config("spark.driver.memory", "512m").getOrCreate())
    yield s
    s.stop()


def _write(tmp: Path, name: str, doc: dict) -> str:
    p = tmp / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(gzip.compress(json.dumps(doc).encode()))
    return "file://" + p.as_posix()


def frames_for(spark, obs_pages: list[dict], taxa=True, places=True):
    import tempfile
    tmp = Path(tempfile.mkdtemp(prefix="bbi_fixture_"))
    files = []
    for i, page in enumerate(obs_pages):
        path = _write(tmp, f"observations/page_{i + 1:04d}.json.gz", page)
        files.append(BronzeFile(path, "observations", f"2026-11-28T01:0{i}:00+00:00"))
    for ent, on in (("taxa", taxa), ("places", places)):
        if on:
            path = _write(tmp, f"{ent}/page_0001.json.gz", fixture(f"{ent}_page"))
            files.append(BronzeFile(path, ent, "2026-11-28T02:00:00+00:00"))
    reads = {e: read_entity(spark, files, e) for e in
             ("observations", "taxa", "places")}
    frames, rejects = build_silver_frames(
        reads["observations"].df if reads["observations"].stats else None,
        reads["taxa"].df if reads["taxa"].stats else None,
        reads["places"].df if reads["places"].stats else None)
    return frames, rejects, reads


def rows(df):
    return [r.asDict() for r in df.collect()]


def test_observation_columns_types_and_utc(spark):
    page = fixture("observations_page")
    frames, rejects, _ = frames_for(spark, [page])
    obs = {r["observation_id"]: r for r in rows(frames["observations"])}
    assert len(obs) == len(page["results"])
    src = page["results"][0]
    o = obs[src["id"]]
    # created_at "...-03:00" -> same instant in UTC
    expected = datetime.fromisoformat(src["created_at"]).astimezone(timezone.utc).replace(tzinfo=None)
    assert o["created_at"] == expected
    assert o["latitude"] == pytest.approx(src["geojson"]["coordinates"][1])
    assert o["longitude"] == pytest.approx(src["geojson"]["coordinates"][0])
    assert o["is_obscured"] is src["obscured"]
    assert o["user_id"] == src["user"]["id"]
    assert len(o["record_hash"]) == 64
    assert list(frames["observations"].columns) == SPECS["observations"].staged_columns
    # observations without a taxon keep taxon_id NULL
    assert any(r["taxon_id"] is None for r in obs.values())
    assert rejects is None or rejects.filter("severity = 'reject'").count() == 0


def test_children_are_not_cross_multiplied(spark):
    page = fixture("observations_page")
    frames, _, _ = frames_for(spark, [page])
    res = page["results"]
    assert frames["identifications"].count() == sum(len(o["identifications"]) for o in res)
    assert frames["observation_photos"].count() == sum(len(o["observation_photos"]) for o in res)
    assert frames["photos"].count() == len({p["id"] for o in res for p in o["photos"]})
    assert frames["observation_places"].count() == sum(len(set(o["place_ids"])) for o in res)
    assert frames["annotations"].count() == sum(len(o["annotations"]) for o in res)
    assert frames["comments"].count() == sum(len(o["comments"]) for o in res)
    assert frames["observation_field_values"].count() == sum(len(o["ofvs"]) for o in res)
    assert frames["observation_projects"].count() == sum(len(o["project_observations"]) for o in res)
    assert frames["observation_sounds"].count() == sum(len(o["sounds"]) for o in res)
    s = rows(frames["observation_sounds"])[0]
    assert s["observation_sound_id"] is not None          # filled from observation_sounds
    ph = rows(frames["photos"])[0]
    assert "{size}" in ph["url_template"] and ph["host"]


def test_dedup_keeps_latest_version_and_hash_changes(spark):
    page = fixture("observations_page")
    newer = copy.deepcopy(page)
    o = newer["results"][0]
    o["updated_at"] = "2030-01-01T00:00:00+00:00"
    o["species_guess"] = "changed guess"
    o["identifications"] = o["identifications"][:1]            # one identification removed
    frames, _, _ = frames_for(spark, [page, newer])
    got = {r["observation_id"]: r for r in rows(frames["observations"])}[o["id"]]
    assert got["species_guess"] == "changed guess"
    assert got["source_file_path"].endswith("page_0002.json.gz")
    ids = rows(frames["identifications"].filter(f"observation_id = {o['id']}"))
    assert len(ids) == 1                                       # children from the latest version only
    base, _, _ = frames_for(spark, [page])
    old = {r["observation_id"]: r for r in rows(base["observations"])}[o["id"]]
    assert old["record_hash"] != got["record_hash"]
    again, _, _ = frames_for(spark, [page])
    same = {r["observation_id"]: r for r in rows(again["observations"])}[o["id"]]
    assert same["record_hash"] == old["record_hash"]          # deterministic


def test_rejects_and_coordinate_validation(spark):
    page = fixture("observations_page")
    bad = copy.deepcopy(page)
    bad["results"][0]["id"] = None
    bad["results"][1]["geojson"]["coordinates"] = [-200.0, 95.0]
    bad["results"][1]["location"] = "95.0,-200.0"
    frames, rejects, _ = frames_for(spark, [bad])
    rj = rows(rejects)
    assert any(r["severity"] == "reject" and r["file_path"].endswith("page_0001.json.gz") for r in rj)
    assert any(r["severity"] == "warning" and r["record_id"] == str(bad["results"][1]["id"]) for r in rj)
    obs = {r["observation_id"]: r for r in rows(frames["observations"])}
    assert len(obs) == len(page["results"]) - 1
    assert obs[bad["results"][1]["id"]]["latitude"] is None


def test_schema_drift_detection():
    stats = [{"file": "f1", "entity": "observations", "records": 2,
              "keys": {"id": 2, "brand_new_field": 1, "votes": 2}}]
    drift = detect_drift("observations", stats)
    kinds = {(d["field_path"], d["drift_type"]) for d in drift}
    assert ("brand_new_field", "unexpected") in kinds
    assert ("votes", "unexpected") not in kinds                # known, deliberately ignored
    assert ("taxon", "missing") in kinds


def test_taxa_enrichment_ancestors_and_places(spark):
    frames, _, _ = frames_for(spark, [fixture("observations_page")])
    tx_page = fixture("taxa_page")["results"]
    taxa = {r["taxon_id"]: r for r in rows(frames["taxa"])}
    enriched = [taxa[t["id"]] for t in tx_page]
    assert all(t["is_enriched"] for t in enriched)
    assert all(t["enrichment_hash"] is not None for t in enriched)
    assert not any(r["is_enriched"] for i, r in taxa.items() if i not in {t["id"] for t in tx_page})
    # ancestors of enriched taxa are taxa rows too (names come from /taxa `ancestors`)
    anc_ids = {a["id"] for t in tx_page for a in t.get("ancestors") or []}
    assert anc_ids <= set(taxa)
    # full /taxa records omit the taxon itself from ancestor_ids: the closure always ends with it
    t0 = tx_page[0]
    closure = rows(frames["taxon_ancestors"].filter(f"taxon_id = {t0['id']}"))
    expected = t0["ancestor_ids"] if t0["ancestor_ids"][-1] == t0["id"] else t0["ancestor_ids"] + [t0["id"]]
    assert sorted(r["depth"] for r in closure) == list(range(len(expected)))
    assert max(closure, key=lambda r: r["depth"])["ancestor_taxon_id"] == t0["id"]
    cs = rows(frames["taxon_conservation_statuses"])
    assert len(cs) == sum(len(t.get("conservation_statuses") or []) for t in tx_page)
    places = {r["place_id"]: r for r in rows(frames["places"])}
    muni = next(p for p in fixture("places_page")["results"] if p["admin_level"] == 20)
    pm = places[muni["id"]]
    assert pm["is_brazil_admin"] and pm["parent_place_id"] == muni["ancestor_place_ids"][-2]
    assert pm["bbox_min_lat"] <= pm["bbox_max_lat"] and pm["bbox_min_lon"] <= pm["bbox_max_lon"]
