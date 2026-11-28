import gzip
import json
from datetime import date, datetime, timedelta, timezone

from conftest import FakeResponse, FakeS3, MemoryRepo, observation_api
from ingestion.bronze import BronzeWriter
from ingestion.observations import (FULL_PIPELINE, INCREMENTAL_PIPELINE, daily_windows,
                                    full_scope_key, incremental_scope_key, run_full_load,
                                    run_incremental, window_bounds)
from ingestion.reference import collect_ids, run_reference

T0 = datetime(2026, 11, 28, 10, 0, 0, tzinfo=timezone.utc)


def _deps(make_client, handler):
    repo, s3 = MemoryRepo(), FakeS3()
    writer = BronzeWriter(s3, "bronze")
    clients = []

    def factory(run_id):
        c = make_client(handler, repo=repo, run_id=run_id)
        clients.append(c)
        return c
    return repo, s3, writer, factory, clients


def test_daily_windows_and_bounds():
    w = daily_windows(date(2026, 11, 20), date(2026, 11, 24), window_days=2)
    assert w == [(date(2026, 11, 20), date(2026, 11, 21)), (date(2026, 11, 22), date(2026, 11, 23)),
                 (date(2026, 11, 24), date(2026, 11, 24))]
    assert window_bounds(date(2026, 11, 20), date(2026, 11, 20)) == (
        "2026-11-20T00:00:00+00:00", "2026-11-20T23:59:59+00:00")


def test_full_load_writes_pages_registers_files_and_completes_window(make_client, settings):
    repo, s3, writer, factory, clients = _deps(make_client, observation_api(list(range(1, 251))))
    out = run_full_load(settings=settings, repo=repo, writer=writer, client_factory=factory,
                        start_date=date(2026, 11, 20), end_date=date(2026, 11, 20), now=lambda: T0)
    assert out["status"] == "success" and out["pages"] == 2 and out["records"] == 250
    keys = sorted(k for _, k in s3.objects)
    run_id = out["run_id"]
    assert keys == [f"inaturalist/observations/year=2026/month=11/day=28/run_id={run_id}/"
                    f"page_000{i}.json.gz" for i in (1, 2)]
    params = clients[0].session.calls[0][1]
    assert params["created_d1"] == "2026-11-20T00:00:00+00:00"
    assert params["created_d2"] == "2026-11-20T23:59:59+00:00"
    assert params["quality_grade"] == "research" and params["locale"] == "pt-BR"
    assert [f.record_count for f in repo.files] == [200, 50]
    assert repo.files[1].min_id == 201 and repo.files[1].max_id == 250
    scope = full_scope_key(6878, "research", *window_bounds(date(2026, 11, 20), date(2026, 11, 20)))
    wm = repo.get_watermark(FULL_PIPELINE, scope)
    assert wm.status == "complete" and wm.last_id == 250


def test_full_load_rerun_skips_complete_window_and_never_overwrites(make_client, settings):
    repo, s3, writer, factory, clients = _deps(make_client, observation_api(list(range(1, 51))))
    kw = dict(settings=settings, repo=repo, writer=writer, client_factory=factory,
              start_date=date(2026, 11, 20), end_date=date(2026, 11, 20), now=lambda: T0)
    first = run_full_load(**kw)
    n_objects = len(s3.objects)
    second = run_full_load(**kw)
    assert second["status"] == "success" and second["windows_skipped"] == 1
    assert second["pages"] == 0 and len(s3.objects) == n_objects
    assert clients[1].session.calls == []                 # no API call at all
    forced = run_full_load(**kw, force=True)              # re-extract -> new run_id, new keys
    assert forced["pages"] == 1 and len(s3.objects) == n_objects + 1
    assert first["run_id"] != forced["run_id"]


def test_full_load_resumes_from_checkpoint(make_client, settings):
    repo, s3, writer, factory, clients = _deps(make_client, observation_api(list(range(1, 501))))
    kw = dict(settings=settings, repo=repo, writer=writer, client_factory=factory,
              start_date=date(2026, 11, 20), end_date=date(2026, 11, 20), per_page=100,
              now=lambda: T0)
    part = run_full_load(**kw, max_pages=2)
    assert part["windows_partial"] == 1 and part["records"] == 200
    scope = full_scope_key(6878, "research", *window_bounds(date(2026, 11, 20), date(2026, 11, 20)))
    assert repo.get_watermark(FULL_PIPELINE, scope).status == "in_progress"
    assert repo.get_watermark(FULL_PIPELINE, scope).last_id == 200
    rest = run_full_load(**kw)
    assert clients[1].session.calls[0][1]["id_above"] == 200   # no re-extraction
    assert rest["records"] == 300
    assert repo.get_watermark(FULL_PIPELINE, scope).status == "complete"
    assert sum(f.record_count for f in repo.files) == 500


def test_full_load_failure_keeps_checkpoint_of_last_stored_page(make_client, settings):
    calls = {"n": 0}
    good = observation_api(list(range(1, 1001)))

    def handler(url, params):
        calls["n"] += 1
        if calls["n"] == 3:
            return FakeResponse(403, b"<!DOCTYPE html>Just a moment", {"Content-Type": "text/html"})
        return good(url, params)
    repo, s3, writer, factory, _ = _deps(make_client, handler)
    out = run_full_load(settings=settings, repo=repo, writer=writer, client_factory=factory,
                        start_date=date(2026, 11, 20), end_date=date(2026, 11, 20), per_page=100,
                        now=lambda: T0)
    assert out["status"] == "failed" and "BlockedError" in out["error"]
    scope = full_scope_key(6878, "research", *window_bounds(date(2026, 11, 20), date(2026, 11, 20)))
    wm = repo.get_watermark(FULL_PIPELINE, scope)
    assert (wm.status, wm.last_id) == ("in_progress", 200)
    assert len(repo.files) == 2 and repo.runs[out["run_id"]]["status"] == "failed"


def test_incremental_watermark_rules(make_client, settings):
    repo, s3, writer, factory, clients = _deps(make_client, observation_api(list(range(1, 11))))
    kw = dict(settings=settings, repo=repo, writer=writer, client_factory=factory,
              overlap_hours=2, initial_lookback_hours=24)
    first = run_incremental(**kw, now=lambda: T0)
    # no watermark yet: since = start - lookback - overlap
    assert first["updated_since"] == (T0 - timedelta(hours=26)).isoformat()
    assert "quality_grade" not in clients[0].session.calls[0][1]      # any grade by default
    scope = incremental_scope_key(6878, None)
    assert repo.get_watermark(INCREMENTAL_PIPELINE, scope).watermark_ts == T0

    t1 = T0 + timedelta(hours=1)
    second = run_incremental(**kw, now=lambda: t1)
    assert second["updated_since"] == (T0 - timedelta(hours=2)).isoformat()   # wm - overlap
    assert repo.get_watermark(INCREMENTAL_PIPELINE, scope).watermark_ts == t1


def test_incremental_failure_does_not_move_watermark(make_client, settings):
    calls = {"n": 0}
    good = observation_api(list(range(1, 501)))

    def handler(url, params):
        calls["n"] += 1
        if calls["n"] >= 2:                      # page 1 stored, then the API stays down
            return FakeResponse(503, b"down")
        return good(url, params)
    repo, s3, writer, factory, _ = _deps(make_client, handler)
    scope = incremental_scope_key(6878, None)
    repo.upsert_watermark(INCREMENTAL_PIPELINE, scope, run_id="x", watermark_ts=T0,
                          status="complete")
    out = run_incremental(settings=settings, repo=repo, writer=writer, client_factory=factory,
                          now=lambda: T0 + timedelta(hours=1))
    assert out["status"] == "failed"
    assert repo.get_watermark(INCREMENTAL_PIPELINE, scope).watermark_ts == T0


def test_collect_ids():
    obs = [{"id": 1, "place_ids": [6878, 13334], "taxon": {"id": 5},
            "identifications": [{"taxon": {"id": 5}}, {"taxon": {"id": 9}}],
            "community_taxon_id": 7},
           {"id": 2, "place_ids": [6878], "taxon": None, "identifications": []}]
    assert collect_ids(obs) == {"places": {6878, 13334}, "taxa": {5, 7, 9}}


def test_reference_fetches_each_id_once(make_client, settings):
    def handler(url, params):
        entity, ids = url.rsplit("/", 2)[-2:]
        wanted = [int(i) for i in ids.split(",")]
        found = [i for i in wanted if i != 999]           # 999 does not exist
        return FakeResponse(200, {"total_results": len(found), "page": 1, "per_page": len(found),
                                  "results": [{"id": i} for i in found]})
    repo, s3, writer, factory, clients = _deps(make_client, handler)
    page = json.dumps({"results": [{"id": 1, "place_ids": list(range(1, 151)) + [999],
                                    "taxon": {"id": 42}, "identifications": []}]}).encode()
    s3.objects[("bronze", "obs/page_0001.json.gz")] = {"Body": gzip.compress(page), "Metadata": {}}
    from ingestion.metadata_repo import FileRecord
    repo.files.append(FileRecord("s3://bronze/obs/page_0001.json.gz", "observations", "r0", 1,
                                 None, "u", {}, 200, 1, 1, 1, 1, 1, 1, "x" * 64, T0))
    out = run_reference(settings=settings, repo=repo, writer=writer, client_factory=factory,
                        s3_client=s3, now=lambda: T0)
    assert out["runs"]["places"]["ids_requested"] == 151
    assert out["runs"]["places"]["pages"] == 2              # batches of 100
    assert out["runs"]["taxa"]["pages"] == 1
    assert repo.reference[("places", 999)] == "not_found"
    assert "locale" in clients[1].session.calls[0][1]       # taxa in pt-BR
    again = run_reference(settings=settings, repo=repo, writer=writer, client_factory=factory,
                          s3_client=s3, now=lambda: T0)
    assert again["runs"]["places"]["ids_requested"] == 0 and again["runs"]["places"]["pages"] == 0
