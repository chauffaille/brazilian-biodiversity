"""Test doubles: fake HTTP session, fake S3, in-memory metadata repo. No network, no DB."""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Callable, Optional

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ingestion.config import Settings  # noqa: E402
from ingestion.http_client import InatClient, RequestBudget, TokenBucket  # noqa: E402
from ingestion.metadata_repo import Watermark  # noqa: E402


class FakeResponse:
    def __init__(self, status: int, body, headers: Optional[dict] = None, url: str = ""):
        self.status_code = status
        self.content = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.headers = headers or {"Content-Type": "application/json; charset=utf-8"}
        self.url = url


class FakeSession:
    """`handler(url, params)` returns a FakeResponse or raises; or pass a list to replay."""

    def __init__(self, handler):
        self.headers: dict = {}
        self.calls: list[tuple[str, dict]] = []
        self._handler = handler

    def get(self, url, params=None, timeout=None):
        params = dict(params or {})
        self.calls.append((url, params))
        if isinstance(self._handler, list):
            item = self._handler.pop(0)
            if isinstance(item, Exception):
                raise item
            item.url = item.url or url
            return item
        resp = self._handler(url, params)
        resp.url = resp.url or url
        return resp


class S3Error(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class FakeS3:
    def __init__(self):
        self.objects: dict[tuple[str, str], dict] = {}
        self.race_keys: set[str] = set()   # keys that "appear" between head and put

    def head_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise S3Error("404")
        return {"Metadata": self.objects[(Bucket, Key)]["Metadata"]}

    def put_object(self, Bucket, Key, Body, ContentType=None, Metadata=None, IfNoneMatch=None):
        if Key in self.race_keys:
            raise S3Error("PreconditionFailed")
        if IfNoneMatch == "*" and (Bucket, Key) in self.objects:
            raise S3Error("PreconditionFailed")
        for v in (Metadata or {}).values():
            v.encode("ascii")
        self.objects[(Bucket, Key)] = {"Body": Body, "Metadata": Metadata, "ContentType": ContentType}

    def get_object(self, Bucket, Key):
        import io
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)]["Body"])}


class MemoryRepo:
    def __init__(self):
        self.runs: dict[str, dict] = {}
        self.files: list = []
        self.watermarks: dict[tuple[str, str], Watermark] = {}
        self.requests: list = []
        self.reference: dict[tuple[str, int], str] = {}
        self.requests_today = 0

    def start_run(self, run_id, pipeline, entity, mode, params, started_at,
                  airflow_dag_id=None, airflow_run_id=None):
        self.runs[run_id] = {"pipeline": pipeline, "entity": entity, "mode": mode,
                             "params": params, "started_at": started_at, "status": "running"}

    def finish_run(self, run_id, status, stats, error_message=None):
        self.runs[run_id].update(status=status, stats=stats, error=error_message)

    def register_file(self, rec):
        assert all(f.file_path != rec.file_path for f in self.files)
        self.files.append(rec)

    def get_watermark(self, pipeline, scope_key):
        return self.watermarks.get((pipeline, scope_key))

    def upsert_watermark(self, pipeline, scope_key, *, run_id, watermark_ts=None, last_id=None,
                         status="in_progress"):
        old = self.watermarks.get((pipeline, scope_key))
        self.watermarks[(pipeline, scope_key)] = Watermark(
            pipeline, scope_key,
            watermark_ts if watermark_ts is not None else (old.watermark_ts if old else None),
            last_id if last_id is not None else (old.last_id if old else None), status)

    def log_request(self, run_id, entry):
        self.requests.append((run_id, entry))

    def count_requests_today(self):
        return self.requests_today

    def observation_files_registered_between(self, since, until):
        return [f.file_path for f in self.files if f.entity == "observations" and f.record_count]

    def known_reference_ids(self, entity, ids):
        return {i for i in ids if (entity, i) in self.reference}

    def mark_reference_ids(self, entity, ids, status, run_id, file_path):
        for i in ids:
            self.reference[(entity, i)] = status


@pytest.fixture
def settings():
    return Settings(requests_per_minute=60, daily_request_budget=1000, s3_access_key="k",
                    s3_secret_key="s")


@pytest.fixture
def sleeps():
    return []


@pytest.fixture
def make_client(settings, sleeps):
    def _make(handler, budget: Optional[RequestBudget] = None, repo=None, run_id="r") -> InatClient:
        clock = [0.0]

        def sleep(s):
            sleeps.append(s)
            clock[0] += s

        limiter = TokenBucket(settings.requests_per_minute, clock=lambda: clock[0], sleep=sleep)
        logger = (lambda e: repo.log_request(run_id, e)) if repo else None
        return InatClient(settings, budget or RequestBudget(settings.daily_request_budget),
                          session=FakeSession(handler), limiter=limiter, request_logger=logger,
                          sleep=sleep)
    return _make


def observation_api(all_ids: list[int], extra: Callable[[int], dict] = lambda i: {}):
    """Fake /observations honouring id_above + per_page (capped at 200)."""
    def handler(url, params):
        assert "page" not in params
        above = int(params.get("id_above", 0))
        per_page = min(int(params.get("per_page", 30)), 200)
        ids = [i for i in sorted(all_ids) if i > above][:per_page]
        return FakeResponse(200, {"total_results": len([i for i in all_ids if i > above]),
                                  "page": 1, "per_page": per_page,
                                  "results": [{"id": i, **extra(i)} for i in ids]})
    return handler
