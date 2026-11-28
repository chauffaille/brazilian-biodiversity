import gzip
from datetime import datetime, timezone

import pytest

from conftest import FakeResponse, FakeS3, observation_api
from ingestion.bronze import BronzeWriter, ObjectExistsError, bronze_key
from ingestion.pagination import iterate_id_pages


def test_pagination_uses_id_above_and_stops_on_short_page(make_client):
    ids = list(range(1, 451))                       # 200 + 200 + 50
    client = make_client(observation_api(ids))
    pages = list(iterate_id_pages(client, "/observations", {"place_id": 6878}, per_page=200))
    assert [p.record_count for p in pages] == [200, 200, 50]
    sent = [c[1] for c in client.session.calls]
    assert [s.get("id_above") for s in sent] == [None, 200, 400]
    assert all(s["order_by"] == "id" and s["order"] == "asc" and "page" not in s for s in sent)
    assert pages[-1].is_last and not pages[0].is_last
    assert (pages[1].min_id, pages[1].max_id) == (201, 400)


def test_pagination_exact_multiple_ends_with_empty_page(make_client):
    client = make_client(observation_api(list(range(1, 401))))
    pages = list(iterate_id_pages(client, "/observations", {}, per_page=200))
    assert [p.record_count for p in pages] == [200, 200, 0]


def test_pagination_uses_echoed_per_page(make_client):
    # ask for 500, the API silently caps at 200: must keep paging, not stop
    client = make_client(observation_api(list(range(1, 301))))
    pages = list(iterate_id_pages(client, "/observations", {}, per_page=500))
    assert [p.record_count for p in pages] == [200, 100]


def test_pagination_resume_and_max_pages(make_client):
    client = make_client(observation_api(list(range(1, 1001))))
    pages = list(iterate_id_pages(client, "/observations", {}, start_id_above=500,
                                  per_page=100, max_pages=2))
    assert [p.min_id for p in pages] == [501, 601] and not pages[-1].is_last


def test_pagination_rejects_page_param(make_client):
    client = make_client(observation_api([1]))
    with pytest.raises(ValueError):
        list(iterate_id_pages(client, "/observations", {"page": 2}))


def test_bronze_key_layout():
    started = datetime(2026, 11, 28, 1, 2, 3, tzinfo=timezone.utc)
    key = bronze_key("inaturalist", "observations", started, "abc", 7)
    assert key == ("inaturalist/observations/year=2026/month=11/day=28/run_id=abc/"
                   "page_0007.json.gz")
    with pytest.raises(ValueError):
        bronze_key("inaturalist", "observations", started, "abc", 0)


def test_bronze_write_keeps_original_bytes_and_metadata():
    s3 = FakeS3()
    w = BronzeWriter(s3, "bronze")
    raw = '{"results":[{"id":1,"place_guess":"São Paulo"}]}'.encode()
    obj = w.write("k/page_0001.json.gz", raw, {"request-params": {"place_id": 6878, "q": "ã"}})
    stored = s3.objects[("bronze", "k/page_0001.json.gz")]
    assert gzip.decompress(stored["Body"]) == raw          # gzip only, body unchanged
    assert stored["ContentType"] == "application/gzip"
    assert stored["Metadata"]["sha256-raw"] == obj.sha256_raw
    assert obj.bytes_raw == len(raw) and obj.uri == "s3://bronze/k/page_0001.json.gz"


def test_bronze_never_overwrites():
    s3 = FakeS3()
    w = BronzeWriter(s3, "bronze")
    w.write("k/page_0001.json.gz", b"{}")
    with pytest.raises(ObjectExistsError):
        w.write("k/page_0001.json.gz", b'{"other": 1}')
    assert gzip.decompress(s3.objects[("bronze", "k/page_0001.json.gz")]["Body"]) == b"{}"


def test_bronze_conditional_put_race_is_refused():
    s3 = FakeS3()
    s3.race_keys.add("k/page_0002.json.gz")       # HEAD says absent, PUT gets 412
    with pytest.raises(ObjectExistsError):
        BronzeWriter(s3, "bronze").write("k/page_0002.json.gz", b"{}")
