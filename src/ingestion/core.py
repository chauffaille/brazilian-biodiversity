"""Shared run context: one pipeline run = one run_id, one Bronze folder, one pipeline_runs row."""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional

from .bronze import BronzeWriter, bronze_key
from .config import Settings
from .http_client import InatClient, RequestBudget
from .metadata_repo import FileRecord, MetadataRepo
from .pagination import Page

log = logging.getLogger(__name__)

ClientFactory = Callable[[str], InatClient]   # run_id -> client (its request logger knows the run)


@dataclass
class RunStats:
    pages: int = 0
    records: int = 0
    bytes: int = 0
    requests: int = 0
    windows_done: int = 0
    windows_skipped: int = 0
    windows_partial: int = 0
    files: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {"pages": self.pages, "records": self.records, "bytes": self.bytes,
                "requests": self.requests, "windows_done": self.windows_done,
                "windows_skipped": self.windows_skipped, "windows_partial": self.windows_partial}


class Run:
    def __init__(self, *, settings: Settings, repo: MetadataRepo, writer: BronzeWriter,
                 client_factory: ClientFactory, pipeline: str, entity: str, mode: str,
                 params: dict, airflow_dag_id: Optional[str] = None,
                 airflow_run_id: Optional[str] = None,
                 now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> None:
        self.settings = settings
        self.repo = repo
        self.writer = writer
        self.pipeline = pipeline
        self.entity = entity
        self.mode = mode
        self.params = params
        self.run_id = str(uuid.uuid4())
        self.started_at = now().replace(microsecond=0)
        self.stats = RunStats()
        self.next_page = 1
        repo.start_run(self.run_id, pipeline, entity, mode, params, self.started_at,
                       airflow_dag_id, airflow_run_id)
        self.client = client_factory(self.run_id)

    def store(self, page_number: int, resp, *, record_count: int, min_id, max_id,
              total_results, window_key: Optional[str]) -> str:
        key = bronze_key(self.settings.bronze_prefix, self.entity, self.started_at, self.run_id,
                         page_number)
        meta = {"run-id": self.run_id, "entity": self.entity, "page": page_number,
                "request-url": resp.url, "request-params": resp.params,
                "http-status": resp.status_code, "record-count": record_count,
                "fetched-at": resp.fetched_at.isoformat(), "window": window_key or ""}
        obj = self.writer.write(key, resp.body, meta)
        self.repo.register_file(FileRecord(
            file_path=obj.uri, entity=self.entity, run_id=self.run_id, page=page_number,
            window_key=window_key, request_url=resp.url, request_params=resp.params,
            http_status=resp.status_code, record_count=record_count, total_results=total_results,
            min_id=min_id, max_id=max_id, bytes_raw=obj.bytes_raw, bytes_stored=obj.bytes_stored,
            sha256_raw=obj.sha256_raw, fetched_at=resp.fetched_at))
        self.stats.pages += 1
        self.stats.records += record_count
        self.stats.bytes += obj.bytes_stored
        self.stats.files.append(obj.uri)
        log.info("stored %s (%d records)", obj.uri, record_count)
        return obj.uri

    def store_page(self, page: Page, window_key: Optional[str]) -> str:
        uri = self.store(self.next_page, page.response, record_count=page.record_count,
                         min_id=page.min_id, max_id=page.max_id,
                         total_results=page.total_results, window_key=window_key)
        self.next_page += 1
        return uri

    def finish(self, status: str, error: Optional[str] = None) -> dict:
        self.stats.requests = self.client.requests_made
        self.repo.finish_run(self.run_id, status, self.stats.as_dict(), error)
        out = {"run_id": self.run_id, "status": status, **self.stats.as_dict()}
        if error:
            out["error"] = error
        log.info("run %s finished: %s", self.run_id, out)
        return out


def seeded_budget(settings: Settings, repo: MetadataRepo) -> RequestBudget:
    return RequestBudget(settings.daily_request_budget, used_today=repo.count_requests_today())
