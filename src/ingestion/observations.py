"""Observation extractors: full (historical) load by created_d1/created_d2 windows and
incremental load by updated_since. Both page with order_by=id&order=asc + id_above."""
from __future__ import annotations

import logging
from datetime import date, datetime, time, timedelta, timezone
from typing import Callable, Optional

from .bronze import BronzeWriter
from .config import Settings
from .core import ClientFactory, Run
from .http_client import IngestionError
from .metadata_repo import MetadataRepo
from .pagination import iterate_id_pages

log = logging.getLogger(__name__)

FULL_PIPELINE = "observations_full"
INCREMENTAL_PIPELINE = "observations_incremental"


def daily_windows(start: date, end: date, window_days: int = 1) -> list[tuple[date, date]]:
    """Inclusive [start, end] split into windows of `window_days` days (last one shorter)."""
    if end < start:
        raise ValueError("end_date must be >= start_date")
    if window_days < 1:
        raise ValueError("window_days must be >= 1")
    out, d = [], start
    while d <= end:
        last = min(d + timedelta(days=window_days - 1), end)
        out.append((d, last))
        d = last + timedelta(days=1)
    return out


def window_bounds(first: date, last: date) -> tuple[str, str]:
    """created_d1 / created_d2 are inclusive date-times; created_at has 1 s resolution."""
    d1 = datetime.combine(first, time(0, 0, 0), tzinfo=timezone.utc)
    d2 = datetime.combine(last, time(23, 59, 59), tzinfo=timezone.utc)
    return d1.isoformat(), d2.isoformat()


def full_scope_key(place_id: int, quality_grade: Optional[str], d1: str, d2: str) -> str:
    return f"place={place_id}|quality={quality_grade or 'any'}|created={d1}..{d2}"


def incremental_scope_key(place_id: int, quality_grade: Optional[str]) -> str:
    return f"place={place_id}|quality={quality_grade or 'any'}"


def _base_params(settings: Settings, place_id: int, quality_grade: Optional[str]) -> dict:
    params = {"place_id": place_id, "locale": settings.locale,
              "preferred_place_id": settings.place_id}
    if quality_grade:
        params["quality_grade"] = quality_grade
    return params


def run_full_load(*, settings: Settings, repo: MetadataRepo, writer: BronzeWriter,
                  client_factory: ClientFactory, start_date: date, end_date: date,
                  place_id: Optional[int] = None, quality_grade: Optional[str] = "research",
                  per_page: Optional[int] = None, window_days: int = 1,
                  max_pages: Optional[int] = None, force: bool = False,
                  airflow_dag_id: Optional[str] = None,
                  airflow_run_id: Optional[str] = None,
                  now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> dict:
    place_id = place_id or settings.place_id
    per_page = per_page or settings.per_page
    windows = daily_windows(start_date, end_date, window_days)
    params = {"start_date": start_date.isoformat(), "end_date": end_date.isoformat(),
              "place_id": place_id, "quality_grade": quality_grade, "per_page": per_page,
              "window_days": window_days, "max_pages": max_pages, "force": force}
    run = Run(settings=settings, repo=repo, writer=writer, client_factory=client_factory,
              pipeline=FULL_PIPELINE, entity="observations", mode="full", params=params,
              airflow_dag_id=airflow_dag_id, airflow_run_id=airflow_run_id, now=now)
    pages_left = max_pages
    try:
        for first, last in windows:
            d1, d2 = window_bounds(first, last)
            scope = full_scope_key(place_id, quality_grade, d1, d2)
            wm = repo.get_watermark(FULL_PIPELINE, scope)
            if wm and wm.status == "complete" and not force:
                log.info("window %s already complete, skipped", scope)
                run.stats.windows_skipped += 1
                continue
            start_id = (wm.last_id or 0) if (wm and wm.status == "in_progress" and not force) else 0
            if start_id:
                log.info("resuming window %s from id_above=%s", scope, start_id)
            if pages_left is not None and pages_left <= 0:
                run.stats.windows_partial += 1
                break
            base = {**_base_params(settings, place_id, quality_grade),
                    "created_d1": d1, "created_d2": d2}
            complete = False
            last_id = start_id
            for page in iterate_id_pages(run.client, "/observations", base,
                                         start_id_above=start_id, per_page=per_page,
                                         max_pages=pages_left):
                run.store_page(page, window_key=scope)
                last_id = page.max_id or last_id
                complete = page.is_last
                # checkpoint only after the page is stored AND registered
                repo.upsert_watermark(FULL_PIPELINE, scope, run_id=run.run_id, last_id=last_id,
                                      status="complete" if complete else "in_progress")
                if pages_left is not None:
                    pages_left -= 1
            if complete:
                run.stats.windows_done += 1
            else:
                run.stats.windows_partial += 1
                break   # page limit reached: stop, resume next run from the checkpoint
    except IngestionError as exc:
        return run.finish("failed", f"{type(exc).__name__}: {exc}")
    except Exception as exc:  # noqa: BLE001
        run.finish("failed", f"{type(exc).__name__}: {exc}")
        raise
    return run.finish("success")


def run_incremental(*, settings: Settings, repo: MetadataRepo, writer: BronzeWriter,
                    client_factory: ClientFactory, place_id: Optional[int] = None,
                    quality_grade: Optional[str] = None, per_page: Optional[int] = None,
                    overlap_hours: float = 2.0, initial_lookback_hours: float = 24.0,
                    airflow_dag_id: Optional[str] = None, airflow_run_id: Optional[str] = None,
                    now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> dict:
    """updated_since = last watermark - overlap. The watermark becomes this run's start time,
    and only after every page has been stored and registered."""
    place_id = place_id or settings.place_id
    per_page = per_page or settings.per_page
    scope = incremental_scope_key(place_id, quality_grade)
    started_at = now().replace(microsecond=0)      # captured BEFORE the first request
    wm = repo.get_watermark(INCREMENTAL_PIPELINE, scope)
    base_ts = wm.watermark_ts if (wm and wm.watermark_ts) else \
        started_at - timedelta(hours=initial_lookback_hours)
    since = (base_ts - timedelta(hours=overlap_hours)).astimezone(timezone.utc).replace(microsecond=0)
    params = {"place_id": place_id, "quality_grade": quality_grade, "per_page": per_page,
              "overlap_hours": overlap_hours, "initial_lookback_hours": initial_lookback_hours,
              "previous_watermark": wm.watermark_ts.isoformat() if (wm and wm.watermark_ts) else None,
              "updated_since": since.isoformat()}
    run = Run(settings=settings, repo=repo, writer=writer, client_factory=client_factory,
              pipeline=INCREMENTAL_PIPELINE, entity="observations", mode="incremental",
              params=params, airflow_dag_id=airflow_dag_id, airflow_run_id=airflow_run_id,
              now=lambda: started_at)
    window_key = f"{scope}|updated_since={since.isoformat()}"
    base = {**_base_params(settings, place_id, quality_grade), "updated_since": since.isoformat()}
    try:
        for page in iterate_id_pages(run.client, "/observations", base, per_page=per_page):
            run.store_page(page, window_key=window_key)
        repo.upsert_watermark(INCREMENTAL_PIPELINE, scope, run_id=run.run_id,
                              watermark_ts=run.started_at, status="complete")
        run.stats.windows_done = 1
    except IngestionError as exc:
        return run.finish("failed", f"{type(exc).__name__}: {exc}")
    except Exception as exc:  # noqa: BLE001
        run.finish("failed", f"{type(exc).__name__}: {exc}")
        raise
    out = run.finish("success")
    out["updated_since"] = since.isoformat()
    out["new_watermark"] = run.started_at.isoformat()
    return out
