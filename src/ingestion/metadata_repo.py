"""Access to the `metadata` schema (pipeline_runs, ingestion_files, ingestion_watermarks,
reference_ids, api_requests). Every write commits immediately, so a crash never loses a
registered file or checkpoint."""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Optional, Protocol


@dataclass
class Watermark:
    pipeline: str
    scope_key: str
    watermark_ts: Optional[datetime]
    last_id: Optional[int]
    status: str


@dataclass
class FileRecord:
    file_path: str
    entity: str
    run_id: str
    page: int
    window_key: Optional[str]
    request_url: str
    request_params: dict
    http_status: int
    record_count: int
    total_results: Optional[int]
    min_id: Optional[int]
    max_id: Optional[int]
    bytes_raw: int
    bytes_stored: int
    sha256_raw: str
    fetched_at: datetime


class MetadataRepo(Protocol):
    def start_run(self, run_id: str, pipeline: str, entity: str, mode: str, params: dict,
                  started_at: datetime, airflow_dag_id: Optional[str] = None,
                  airflow_run_id: Optional[str] = None) -> None: ...
    def finish_run(self, run_id: str, status: str, stats: dict,
                   error_message: Optional[str] = None) -> None: ...
    def register_file(self, rec: FileRecord) -> None: ...
    def get_watermark(self, pipeline: str, scope_key: str) -> Optional[Watermark]: ...
    def upsert_watermark(self, pipeline: str, scope_key: str, *, run_id: str,
                         watermark_ts: Optional[datetime] = None, last_id: Optional[int] = None,
                         status: str = "in_progress") -> None: ...
    def log_request(self, run_id: Optional[str], entry: dict) -> None: ...
    def count_requests_today(self) -> int: ...
    def observation_files_registered_between(self, since: Optional[datetime],
                                             until: datetime) -> list[str]: ...
    def known_reference_ids(self, entity: str, ids: Iterable[int]) -> set[int]: ...
    def mark_reference_ids(self, entity: str, ids: Iterable[int], status: str, run_id: str,
                           file_path: Optional[str]) -> None: ...


class PostgresMetadataRepo:
    def __init__(self, settings) -> None:
        import psycopg2

        self.conn = psycopg2.connect(host=settings.pg_host, port=settings.pg_port,
                                     dbname=settings.pg_dbname, user=settings.pg_user,
                                     password=settings.pg_password,
                                     application_name="bbi_ingestion")
        self.conn.autocommit = True

    def close(self) -> None:
        self.conn.close()

    def _exec(self, sql: str, params: tuple = ()) -> None:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)

    def _one(self, sql: str, params: tuple = ()):
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    def start_run(self, run_id, pipeline, entity, mode, params, started_at,
                  airflow_dag_id=None, airflow_run_id=None) -> None:
        self._exec(
            """insert into metadata.pipeline_runs
               (run_id, pipeline, entity, mode, status, params, started_at, airflow_dag_id,
                airflow_run_id) values (%s,%s,%s,%s,'running',%s,%s,%s,%s)""",
            (run_id, pipeline, entity, mode, json.dumps(params, default=str), started_at,
             airflow_dag_id, airflow_run_id))

    def finish_run(self, run_id, status, stats, error_message=None) -> None:
        self._exec(
            """update metadata.pipeline_runs set status=%s, finished_at=now(), pages_written=%s,
               records_written=%s, bytes_written=%s, requests_made=%s, error_message=%s
               where run_id=%s""",
            (status, stats.get("pages", 0), stats.get("records", 0), stats.get("bytes", 0),
             stats.get("requests", 0), (error_message or None) and error_message[:4000], run_id))

    def register_file(self, rec: FileRecord) -> None:
        self._exec(
            """insert into metadata.ingestion_files
               (file_path, entity, run_id, page, window_key, request_url, request_params,
                http_status, record_count, total_results, min_id, max_id, bytes_raw,
                bytes_stored, sha256_raw, fetched_at, status)
               values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'pending')""",
            (rec.file_path, rec.entity, rec.run_id, rec.page, rec.window_key, rec.request_url,
             json.dumps(rec.request_params, default=str), rec.http_status, rec.record_count,
             rec.total_results, rec.min_id, rec.max_id, rec.bytes_raw, rec.bytes_stored,
             rec.sha256_raw, rec.fetched_at))

    def get_watermark(self, pipeline, scope_key) -> Optional[Watermark]:
        row = self._one(
            """select pipeline, scope_key, watermark_ts, last_id, status
               from metadata.ingestion_watermarks where pipeline=%s and scope_key=%s""",
            (pipeline, scope_key))
        return Watermark(*row) if row else None

    def upsert_watermark(self, pipeline, scope_key, *, run_id, watermark_ts=None, last_id=None,
                         status="in_progress") -> None:
        self._exec(
            """insert into metadata.ingestion_watermarks
               (pipeline, scope_key, watermark_ts, last_id, status, run_id, updated_at)
               values (%s,%s,%s,%s,%s,%s,now())
               on conflict (pipeline, scope_key) do update set
                 watermark_ts = coalesce(excluded.watermark_ts, ingestion_watermarks.watermark_ts),
                 last_id = coalesce(excluded.last_id, ingestion_watermarks.last_id),
                 status = excluded.status, run_id = excluded.run_id, updated_at = now()""",
            (pipeline, scope_key, watermark_ts, last_id, status, run_id))

    def log_request(self, run_id, entry) -> None:
        self._exec(
            """insert into metadata.api_requests
               (run_id, url, status_code, elapsed_ms, bytes, retry_count, error)
               values (%s,%s,%s,%s,%s,%s,%s)""",
            (run_id, entry.get("url"), entry.get("status_code"), entry.get("elapsed_ms"),
             entry.get("bytes"), entry.get("retry_count", 0), entry.get("error")))

    def count_requests_today(self) -> int:
        return self._one("""select count(*) from metadata.api_requests
                            where requested_at >= date_trunc('day', now() at time zone 'utc')
                                                  at time zone 'utc'""")[0]

    def observation_files_registered_between(self, since, until) -> list[str]:
        with self.conn.cursor() as cur:
            cur.execute(
                """select file_path from metadata.ingestion_files
                   where entity='observations' and record_count > 0
                     and (%s::timestamptz is null or registered_at > %s::timestamptz)
                     and registered_at <= %s
                   order by registered_at""", (since, since, until))
            return [r[0] for r in cur.fetchall()]

    def known_reference_ids(self, entity, ids) -> set[int]:
        ids = list(ids)
        if not ids:
            return set()
        with self.conn.cursor() as cur:
            cur.execute("select id from metadata.reference_ids where entity=%s and id = any(%s)",
                        (entity, ids))
            return {r[0] for r in cur.fetchall()}

    def mark_reference_ids(self, entity, ids, status, run_id, file_path) -> None:
        with self.conn.cursor() as cur:
            cur.executemany(
                """insert into metadata.reference_ids (entity, id, status, run_id, file_path)
                   values (%s,%s,%s,%s,%s) on conflict (entity, id) do update set
                   status=excluded.status, run_id=excluded.run_id, file_path=excluded.file_path,
                   fetched_at=now()""",
                [(entity, i, status, run_id, file_path) for i in ids])
