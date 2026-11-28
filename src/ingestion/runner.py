"""Wiring: build real dependencies (Postgres repo, MinIO writer, HTTP client) from env vars.
Used by the Airflow DAGs and the CLI."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import date
from typing import Iterator, Optional

from .bronze import BronzeWriter, make_s3_client
from .config import Settings
from .core import seeded_budget
from .http_client import InatClient
from .metadata_repo import PostgresMetadataRepo
from .observations import run_full_load, run_incremental
from .reference import run_reference


@contextmanager
def _deps(settings: Optional[Settings] = None) -> Iterator[tuple]:
    settings = settings or Settings()
    repo = PostgresMetadataRepo(settings)
    try:
        s3 = make_s3_client(settings)
        writer = BronzeWriter(s3, settings.bronze_bucket, settings.bronze_prefix)
        budget = seeded_budget(settings, repo)   # shared by every run of this process

        def client_factory(run_id: str) -> InatClient:
            return InatClient(settings, budget,
                              request_logger=lambda entry: repo.log_request(run_id, entry))
        yield settings, repo, writer, client_factory, s3
    finally:
        repo.close()


def _to_date(v) -> date:
    return v if isinstance(v, date) else date.fromisoformat(str(v))


def observations_full(*, start_date, end_date, place_id=None, quality_grade="research",
                      per_page=None, window_days=1, max_pages=None, force=False,
                      airflow_dag_id=None, airflow_run_id=None) -> dict:
    with _deps() as (settings, repo, writer, client_factory, _):
        return run_full_load(settings=settings, repo=repo, writer=writer,
                             client_factory=client_factory, start_date=_to_date(start_date),
                             end_date=_to_date(end_date), place_id=place_id,
                             quality_grade=quality_grade or None, per_page=per_page,
                             window_days=int(window_days),
                             max_pages=int(max_pages) if max_pages else None, force=bool(force),
                             airflow_dag_id=airflow_dag_id, airflow_run_id=airflow_run_id)


def observations_incremental(*, place_id=None, quality_grade=None, per_page=None,
                             overlap_hours=2.0, initial_lookback_hours=24.0,
                             airflow_dag_id=None, airflow_run_id=None) -> dict:
    with _deps() as (settings, repo, writer, client_factory, _):
        return run_incremental(settings=settings, repo=repo, writer=writer,
                               client_factory=client_factory, place_id=place_id,
                               quality_grade=quality_grade or None, per_page=per_page,
                               overlap_hours=float(overlap_hours),
                               initial_lookback_hours=float(initial_lookback_hours),
                               airflow_dag_id=airflow_dag_id, airflow_run_id=airflow_run_id)


def reference_data(*, entities=("places", "taxa"), max_requests=None,
                   airflow_dag_id=None, airflow_run_id=None) -> dict:
    with _deps() as (settings, repo, writer, client_factory, s3):
        return run_reference(settings=settings, repo=repo, writer=writer,
                             client_factory=client_factory, s3_client=s3,
                             entities=tuple(entities),
                             max_requests=int(max_requests) if max_requests else None,
                             airflow_dag_id=airflow_dag_id, airflow_run_id=airflow_run_id)


def deletion_sweep(*, max_requests: int = 50, max_missing_ratio: float = 0.10) -> dict:
    """Budget-aware id-only check of Silver observations against the API (Phase 6)."""
    from common.db import connect
    from .deletions import DeletionRepo, run_deletion_sweep

    settings = Settings()
    meta = PostgresMetadataRepo(settings)
    conn = connect()
    try:
        budget = seeded_budget(settings, meta)

        def client_factory(run_id: str) -> InatClient:
            return InatClient(settings, budget,
                              request_logger=lambda entry: meta.log_request(run_id, entry))
        return run_deletion_sweep(settings=settings, repo=DeletionRepo(conn),
                                  client_factory=client_factory, max_requests=max_requests,
                                  max_missing_ratio=max_missing_ratio)
    finally:
        conn.close()
        meta.close()
