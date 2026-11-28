"""UPSERT / child-sync / idempotency tests against the real PostgreSQL (biodiversity_dw).

Everything runs in ONE transaction that is rolled back at the end, so Silver is untouched.
Skipped when the database is not reachable (e.g. outside the compose network).
"""
from __future__ import annotations

import os
import uuid

import pytest

psycopg2 = pytest.importorskip("psycopg2")

from loading.merge import merge_run  # noqa: E402
from loading.table_specs import MERGE_ORDER  # noqa: E402

OBS = 9_900_000_000_001          # ids far outside the real iNaturalist range
USER, TAXON, PLACE, PHOTO = 9_900_000_000_101, 9_900_000_000_201, 9_900_000_000_301, 9_900_000_000_401


@pytest.fixture
def conn():
    try:
        c = psycopg2.connect(host=os.environ.get("BBI_PG_HOST", "postgres"),
                             dbname=os.environ.get("BBI_PG_DB", "biodiversity_dw"),
                             user=os.environ.get("BBI_PG_USER", "etl_user"),
                             password=os.environ.get("BBI_PG_PASSWORD", ""), connect_timeout=3)
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    yield c
    c.rollback()
    c.close()


def stage(cur, run_id: str, *, updated: str, guess: str, idents: list[int], photos: list[int]):
    t = {"run": run_id, "ts": updated, "f": "s3://bronze/test/page_0001.json.gz"}
    h = lambda *parts: "%064x" % (abs(hash(parts)) % (16 ** 63))  # noqa: E731
    cur.execute("insert into metadata.processing_runs (run_id) values (%(run)s)", t)
    cur.execute("""insert into staging.users (user_id, login, is_stub, etl_run_id, source_updated_at,
                   source_file_path, record_hash) values (%s, 'u', false, %s, %s, %s, %s)""",
                (USER, run_id, updated, t["f"], h("u")))
    cur.execute("""insert into staging.taxa (taxon_id, name, is_enriched, is_stub, etl_run_id,
                   source_updated_at, source_file_path, record_hash)
                   values (%s, 'Taxon test', false, false, %s, %s, %s, %s)""",
                (TAXON, run_id, updated, t["f"], h("t")))
    cur.execute("""insert into staging.observations (observation_id, user_id, taxon_id, species_guess,
                   created_at, quality_grade, etl_run_id, source_updated_at, source_file_path,
                   record_hash) values (%s,%s,%s,%s,'2026-11-01T00:00:00Z','research',%s,%s,%s,%s)""",
                (OBS, USER, TAXON, guess, run_id, updated, t["f"], h("o", guess)))
    for i in idents:
        cur.execute("""insert into staging.identifications (identification_id, observation_id,
                       user_id, taxon_id, is_current, created_at, etl_run_id, source_updated_at,
                       source_file_path, record_hash)
                       values (%s,%s,%s,%s,true,'2026-11-01T00:00:00Z',%s,%s,%s,%s)""",
                    (i, OBS, USER, TAXON, run_id, updated, t["f"], h("i", i)))
    for p in photos:
        cur.execute("""insert into staging.photos (photo_id, url_square, etl_run_id,
                       source_updated_at, source_file_path, record_hash)
                       values (%s,'u',%s,%s,%s,%s)""", (p, run_id, updated, t["f"], h("p", p)))
        cur.execute("""insert into staging.observation_photos (observation_photo_id, observation_id,
                       photo_id, position, etl_run_id, source_updated_at, source_file_path,
                       record_hash) values (%s,%s,%s,0,%s,%s,%s,%s)""",
                    (p + 1000, OBS, p, run_id, updated, t["f"], h("op", p)))
    cur.execute("""insert into staging.observation_places (observation_id, place_id, etl_run_id,
                   source_updated_at, source_file_path, record_hash) values (%s,%s,%s,%s,%s,%s)""",
                (OBS, PLACE, run_id, updated, t["f"], h("pl")))


def merge(conn, **kw):
    run_id = str(uuid.uuid4())
    with conn.cursor() as cur:
        stage(cur, run_id, **kw)
    return merge_run(conn, run_id, [], commit=False).tables


def test_upsert_idempotency_child_sync_and_stale_versions(conn):
    ids, ph = [9_900_000_001_001, 9_900_000_001_002], [PHOTO]
    first = merge(conn, updated="2026-11-28T01:00:00Z", guess="a", idents=ids, photos=ph)
    assert first["observations"].inserted == 1 and first["identifications"].inserted == 2
    assert first["places"].stubs == 1                     # FK holds through a stub place

    again = merge(conn, updated="2026-11-28T01:00:00Z", guess="a", idents=ids, photos=ph)
    assert sum(t.inserted + t.updated + t.deleted for t in again.values()) == 0   # idempotent
    assert again["observations"].skipped == 1

    newer = merge(conn, updated="2026-11-28T02:00:00Z", guess="b", idents=ids[:1], photos=ph)
    assert newer["observations"].updated == 1
    assert newer["identifications"].deleted == 1          # removed in the new version

    older = merge(conn, updated="2026-11-28T00:30:00Z", guess="old", idents=ids, photos=ph)
    assert older["observations"].updated == 0 and older["identifications"].inserted == 0
    assert older["identifications"].deleted == 0          # stale version never syncs children

    with conn.cursor() as cur:
        cur.execute("select species_guess from silver.observations where observation_id=%s", (OBS,))
        assert cur.fetchone()[0] == "b"
        cur.execute("select count(*) from silver.identifications where observation_id=%s", (OBS,))
        assert cur.fetchone()[0] == 1
        cur.execute("select is_stub from silver.places where place_id=%s", (PLACE,))
        assert cur.fetchone()[0] is True
        for name in MERGE_ORDER:                          # staging cleaned for every run
            cur.execute(f"select count(*) from staging.{name} where source_file_path like 's3://bronze/test/%%'")
            assert cur.fetchone()[0] == 0
