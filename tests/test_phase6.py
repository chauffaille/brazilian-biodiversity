"""Phase 6: deletion sweep, DQ check catalogue, JSON logs, stuck-run closer, pre-merge gate."""
from __future__ import annotations

import json
import logging
import os
import uuid

import pytest

from conftest import FakeResponse
from ingestion.deletions import run_deletion_sweep


class FakeDeletionRepo:
    def __init__(self, ids):
        self.ids = ids
        self.applied = []
        self.finished = None

    def start(self, run_id, max_requests):
        self.run_id = run_id

    def ids_to_check(self, limit):
        return self.ids[:limit]

    def apply(self, checked, missing, present):
        self.applied.append((list(checked), list(missing), list(present)))
        return len(missing), 0

    def finish(self, run_id, status, stats, error=None):
        self.finished = (status, dict(stats), error)


def id_api(existing: set[int]):
    def handler(url, params):
        assert params["only_id"] == "true" and "page" not in params
        ids = [int(i) for i in params["id"].split(",")]
        assert len(ids) <= 200
        return FakeResponse(200, {"total_results": 0, "page": 1, "per_page": 200,
                                  "results": [{"id": i} for i in ids if i in existing]})
    return handler


def test_deletion_sweep_marks_missing_ids_within_budget(make_client, settings):
    ids = list(range(1, 451))                          # 3 batches: 200, 200, 50
    existing = set(ids) - {7, 333}
    repo = FakeDeletionRepo(ids)
    out = run_deletion_sweep(settings=settings, repo=repo,
                             client_factory=lambda rid: make_client(id_api(existing)), max_requests=2)
    assert out["status"] == "success" and out["requests"] == 2      # budget: 2 x 200 ids
    assert out["ids_checked"] == 400 and out["deleted"] == 2
    assert sorted(out["deleted_ids"]) == [7, 333]
    assert [len(a[0]) for a in repo.applied] == [200, 200]


def test_deletion_sweep_anomaly_guard_aborts_batch(make_client, settings):
    ids = list(range(1, 201))
    repo = FakeDeletionRepo(ids)
    out = run_deletion_sweep(settings=settings, repo=repo,
                             client_factory=lambda rid: make_client(id_api(set(range(1, 101)))),
                             max_requests=5)
    assert out["aborted"] == 1 and out["deleted"] == 0 and repo.applied == []   # 50% missing


def test_deletion_sweep_api_failure_marks_run_failed(make_client, settings):
    repo = FakeDeletionRepo(list(range(1, 11)))
    out = run_deletion_sweep(settings=settings, repo=repo,
                             client_factory=lambda rid: make_client(
                                 [FakeResponse(403, b"<!DOCTYPE html>", {"Content-Type": "text/html"})]),
                             max_requests=1)
    assert out["status"] == "failed" and repo.finished[0] == "failed" and repo.applied == []


def test_dq_check_catalogue_is_consistent():
    from quality.checks import build_checks
    checks = build_checks(previous_obs_count=1000)
    names = [c.name for c in checks]
    assert len(names) == len(set(names))
    assert {c.severity for c in checks} <= {"error", "warn"}
    for c in checks:
        assert c.kind in {"unexpected_rows", "not_null", "in_set", "row_count_min"}
        if c.kind == "unexpected_rows":
            assert "{batch}" in c.sql
        if c.row_level:   # row-level findings must reference the Bronze file
            assert "as record_id" in c.sql and "as file_path" in c.sql and "as entity" in c.sql
    assert any(c.severity == "error" for c in checks)


def test_json_log_formatter_includes_extras():
    from common.logs import JsonFormatter
    rec = logging.LogRecord("x.y", logging.INFO, __file__, 1, "hello %s", ("world",), None)
    rec.run_id = "abc"
    out = json.loads(JsonFormatter().format(rec))
    assert out["msg"] == "hello world" and out["run_id"] == "abc" and out["level"] == "INFO"


# ------------------------------------------------------------------ real Postgres (rolled back)
@pytest.fixture
def pg():
    psycopg2 = pytest.importorskip("psycopg2")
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


def test_close_stuck_runs_closes_only_old_running_rows(pg):
    from ops.recovery import close_stuck_runs
    old, fresh = str(uuid.uuid4()), str(uuid.uuid4())
    with pg.cursor() as cur:
        cur.execute("insert into metadata.processing_runs (run_id, started_at) values (%s, now() - interval '5 hours')", (old,))
        cur.execute("insert into metadata.processing_runs (run_id) values (%s)", (fresh,))
        cur.execute("""insert into staging.observation_places (observation_id, place_id, etl_run_id,
                       source_updated_at, source_file_path, record_hash)
                       values (1, 1, %s, now(), 'x', repeat('0', 64))""", (old,))
    closed = close_stuck_runs(pg)                        # default Silver timeout: 180 min
    assert old in closed["metadata.processing_runs"] and fresh not in closed["metadata.processing_runs"]
    with pg.cursor() as cur:
        cur.execute("select run_id::text, status from metadata.processing_runs where run_id in (%s, %s)", (old, fresh))
        st = dict(cur.fetchall())
        cur.execute("select count(*) from staging.observation_places where etl_run_id = %s", (old,))
        assert cur.fetchone()[0] == 0                    # leftovers of the killed batch removed
    assert st == {old: "failed", fresh: "running"}


def test_premerge_gate_rejects_duplicate_staging_keys(pg):
    from loading.merge import StagingDuplicateError, check_staging_duplicates
    run = str(uuid.uuid4())
    with pg.cursor() as cur:
        for _ in range(2):
            cur.execute("""insert into staging.observation_places (observation_id, place_id, etl_run_id,
                           source_updated_at, source_file_path, record_hash)
                           values (42, 7, %s, now(), 'x', repeat('0', 64))""", (run,))
    with pytest.raises(StagingDuplicateError):
        check_staging_duplicates(pg, run, commit=False)
    with pg.cursor() as cur:
        cur.execute("""select success, observed_value from metadata.data_quality_results
                       where run_id = %s and check_name = 'staging_observation_places_pk_unique'""", (run,))
        assert cur.fetchone() == (False, "1")


def test_failure_callback_writes_task_failures(pg, monkeypatch):
    import sys
    sys.path.insert(0, "/opt/airflow/plugins")
    bbi_callbacks = pytest.importorskip("bbi_callbacks")

    class TI:
        dag_id, task_id, try_number, max_tries, log_url = "test_dag", "test_task", 3, 2, "http://x/log"
    marker = f"TestError-{uuid.uuid4()}"
    bbi_callbacks.record_task_failure({"ti": TI(), "run_id": "manual__test",
                                       "exception": RuntimeError(marker)})
    with pg.cursor() as cur:   # the callback commits on its own connection
        cur.execute("select dag_id, task_id, try_number from metadata.task_failures where exception like %s",
                    (f"%{marker}%",))
        assert cur.fetchone() == ("test_dag", "test_task", 3)
        cur.execute("delete from metadata.task_failures where exception like %s", (f"%{marker}%",))
    pg.commit()
