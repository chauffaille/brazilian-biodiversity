"""Polite HTTP client for the iNaturalist API v1.

- descriptive User-Agent, timeout
- token-bucket rate limiter (<= 60 req/min, default 50)
- daily request budget (counts every HTTP attempt, retries included)
- retries with exponential backoff + full jitter on 429 / 5xx / timeouts / connection errors,
  honouring Retry-After when the server sends it
- 403 "Result window is too large" -> ResultWindowError (a paging bug, never retried)
- other 401/403 or an HTML (Cloudflare) body -> BlockedError (circuit breaker, never retried)
"""
from __future__ import annotations

import email.utils
import json
import logging
import random
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional

import requests

from .config import Settings

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {500, 502, 503, 504, 520, 521, 522, 524}


# ------------------------------------------------------------------ errors
class IngestionError(Exception):
    """Base class for ingestion errors."""


class ResultWindowError(IngestionError):
    """403 'Result window is too large' - page x per_page > 10,000. Our paging is wrong."""


class BlockedError(IngestionError):
    """401/403 that is not the result-window error, or an HTML challenge page. Stop the run."""


class BudgetExhaustedError(IngestionError):
    """The daily request budget is used up. Stop and resume tomorrow."""


class RetriesExhaustedError(IngestionError):
    """Retryable failures kept happening after the maximum number of attempts."""


class ClientError(IngestionError):
    """Other 4xx (e.g. 400, 404, 422) - not retried."""


# ------------------------------------------------------------------ rate limiting / budget
class TokenBucket:
    """Token bucket: `rate_per_minute` tokens per minute, at most `capacity` stored."""

    def __init__(self, rate_per_minute: float, capacity: float = 1.0,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.rate_per_s = rate_per_minute / 60.0
        self.capacity = capacity
        self._tokens = capacity
        self._clock = clock
        self._sleep = sleep
        self._last = clock()
        self._lock = threading.Lock()

    def acquire(self) -> float:
        """Block until one token is available. Returns the time waited (s)."""
        waited = 0.0
        with self._lock:
            while True:
                now = self._clock()
                self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate_per_s)
                self._last = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return waited
                wait = (1.0 - self._tokens) / self.rate_per_s
                self._sleep(wait)
                waited += wait


class RequestBudget:
    """Daily (UTC) request budget. `used_today` is seeded from metadata.api_requests."""

    def __init__(self, limit: int, used_today: int = 0) -> None:
        self.limit = limit
        self.used = used_today

    @property
    def remaining(self) -> int:
        return max(0, self.limit - self.used)

    def consume(self) -> None:
        if self.used >= self.limit:
            raise BudgetExhaustedError(
                f"daily request budget exhausted ({self.used}/{self.limit})")
        self.used += 1


# ------------------------------------------------------------------ response
@dataclass
class ApiResponse:
    url: str
    params: dict
    status_code: int
    body: bytes                       # original bytes, never modified
    headers: dict
    elapsed_ms: int
    attempts: int
    fetched_at: datetime
    _json: Optional[dict] = field(default=None, repr=False)

    def json(self) -> dict:
        if self._json is None:
            self._json = json.loads(self.body)
        return self._json


RequestLogger = Callable[[dict], None]   # receives one dict per HTTP attempt


def parse_retry_after(value: Optional[str], now: Optional[datetime] = None) -> Optional[float]:
    """Retry-After is either delta-seconds or an HTTP-date."""
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        dt = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    now = now or datetime.now(timezone.utc)
    return max(0.0, (dt - now).total_seconds())


def _looks_like_html(body: bytes, headers: dict) -> bool:
    ctype = {k.lower(): v for k, v in headers.items()}.get("content-type", "")
    return "text/html" in ctype or body.lstrip()[:15].lower().startswith((b"<!doctype", b"<html"))


class InatClient:
    def __init__(self, settings: Settings, budget: RequestBudget,
                 session: Optional[requests.Session] = None,
                 limiter: Optional[TokenBucket] = None,
                 request_logger: Optional[RequestLogger] = None,
                 sleep: Callable[[float], None] = time.sleep,
                 rng: Optional[random.Random] = None) -> None:
        self.settings = settings
        self.budget = budget
        self.session = session or requests.Session()
        self.session.headers.update({"User-Agent": settings.user_agent,
                                     "Accept": "application/json"})
        self.limiter = limiter or TokenBucket(settings.requests_per_minute, sleep=sleep)
        self.request_logger = request_logger
        self.sleep = sleep
        self.rng = rng or random.Random()
        self.requests_made = 0

    # backoff with full jitter: random(0, min(cap, base * 2**attempt))
    def _backoff(self, attempt: int, base: float, cap: float) -> float:
        return self.rng.uniform(0, min(cap, base * (2 ** attempt))) + base / 2

    def _log(self, **kw) -> None:
        if self.request_logger:
            try:
                self.request_logger(kw)
            except Exception:  # noqa: BLE001 - logging must never break ingestion
                log.exception("request logger failed")

    def get(self, path: str, params: Optional[dict] = None) -> ApiResponse:
        url = self.settings.api_base_url.rstrip("/") + path
        params = dict(params or {})
        attempt_5xx = attempt_429 = 0
        attempts = 0
        while True:
            self.budget.consume()
            self.limiter.acquire()
            attempts += 1
            self.requests_made += 1
            fetched_at = datetime.now(timezone.utc)
            t0 = time.monotonic()
            try:
                resp = self.session.get(url, params=params, timeout=self.settings.timeout_s)
            except (requests.Timeout, requests.ConnectionError) as exc:
                elapsed = int((time.monotonic() - t0) * 1000)
                self._log(url=url, params=params, status_code=None, elapsed_ms=elapsed, bytes=0,
                          retry_count=attempts - 1, error=type(exc).__name__)
                if attempt_5xx >= self.settings.max_retries_5xx:
                    raise RetriesExhaustedError(f"{url}: {exc!r} after {attempts} attempts") from exc
                delay = self._backoff(attempt_5xx, base=2.0, cap=60.0)
                attempt_5xx += 1
                log.warning("network error %r, retry %d in %.1fs", exc, attempt_5xx, delay)
                self.sleep(delay)
                continue

            elapsed = int((time.monotonic() - t0) * 1000)
            body = resp.content
            status = resp.status_code
            headers = dict(resp.headers)
            full_url = resp.url or url
            self._log(url=full_url, params=params, status_code=status, elapsed_ms=elapsed,
                      bytes=len(body), retry_count=attempts - 1, error=None)

            if status == 200:
                if _looks_like_html(body, headers):
                    raise BlockedError(f"{full_url}: HTML body with HTTP 200 (challenge page?)")
                api = ApiResponse(full_url, params, status, body, headers, elapsed, attempts,
                                  fetched_at)
                try:
                    payload = api.json()
                except ValueError:
                    payload = None
                if isinstance(payload, dict):
                    return api
                # broken / truncated JSON: treat like a 5xx
                status = 502
                log.warning("invalid JSON body from %s, treating as 502", full_url)

            if status == 429:
                if attempt_429 >= self.settings.max_retries_429:
                    raise RetriesExhaustedError(f"{full_url}: 429 after {attempts} attempts")
                retry_after = parse_retry_after(headers.get("Retry-After")
                                                or headers.get("retry-after"))
                delay = retry_after if retry_after is not None else \
                    self._backoff(attempt_429, base=30.0, cap=900.0)
                attempt_429 += 1
                log.warning("429 from API, retry %d in %.1fs (Retry-After=%s)",
                            attempt_429, delay, retry_after)
                self.sleep(delay)
                continue

            if status in RETRYABLE_STATUS:
                if attempt_5xx >= self.settings.max_retries_5xx:
                    raise RetriesExhaustedError(f"{full_url}: HTTP {status} after {attempts} attempts")
                retry_after = parse_retry_after(headers.get("Retry-After"))
                delay = retry_after if retry_after is not None else \
                    self._backoff(attempt_5xx, base=2.0, cap=60.0)
                attempt_5xx += 1
                log.warning("HTTP %s, retry %d in %.1fs", status, attempt_5xx, delay)
                self.sleep(delay)
                continue

            text = body[:500].decode("utf-8", errors="replace")
            if status == 403 and "Result window is too large" in text:
                raise ResultWindowError(f"{full_url}: {text}")
            if status in (401, 403):
                raise BlockedError(f"{full_url}: HTTP {status} {text[:200]}")
            raise ClientError(f"{full_url}: HTTP {status} {text[:200]}")
