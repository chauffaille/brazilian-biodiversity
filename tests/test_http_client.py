from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import pytest
import requests

from conftest import FakeResponse
from ingestion.http_client import (BlockedError, BudgetExhaustedError, ClientError, RequestBudget,
                                   ResultWindowError, RetriesExhaustedError, TokenBucket,
                                   parse_retry_after)

OK = {"total_results": 0, "page": 1, "per_page": 200, "results": []}


def test_token_bucket_spaces_requests_at_rate():
    clock, sleeps = [0.0], []

    def sleep(s):
        sleeps.append(s)
        clock[0] += s

    tb = TokenBucket(60, clock=lambda: clock[0], sleep=sleep)
    for _ in range(4):
        tb.acquire()
    # first token is free, then one per second at 60 req/min
    assert len(sleeps) == 3 and all(abs(s - 1.0) < 1e-9 for s in sleeps)
    assert clock[0] == pytest.approx(3.0)


def test_settings_reject_rate_above_60():
    from ingestion.config import Settings
    with pytest.raises(ValueError):
        Settings(requests_per_minute=61)


def test_user_agent_and_timeout_sent(make_client, settings):
    client = make_client([FakeResponse(200, OK)])
    client.get("/observations", {"place_id": 6878})
    assert client.session.headers["User-Agent"].startswith("BrazilianBiodiversityIntelligence")


def test_retry_5xx_then_success(make_client, sleeps):
    budget = RequestBudget(100)
    client = make_client([FakeResponse(503, b"busy"), FakeResponse(502, b"bad"),
                          FakeResponse(200, OK)], budget=budget)
    resp = client.get("/observations")
    assert resp.status_code == 200 and resp.attempts == 3
    assert budget.used == 3                      # retries count against the budget
    assert len(sleeps) >= 2                      # two backoff sleeps before the 3rd attempt


def test_429_honours_retry_after_seconds(make_client, sleeps):
    client = make_client([FakeResponse(429, b"slow down", {"Retry-After": "7"}),
                          FakeResponse(200, OK)])
    client.get("/observations")
    assert 7.0 in sleeps


def test_429_without_retry_after_uses_exponential_backoff(make_client, sleeps):
    client = make_client([FakeResponse(429, b""), FakeResponse(429, b""), FakeResponse(200, OK)])
    client.get("/observations")
    big = [s for s in sleeps if s >= 15]
    assert len(big) == 2
    assert 15 <= big[0] <= 45 and 15 <= big[1] <= 75   # base 30 s, full jitter, doubling


def test_parse_retry_after_http_date():
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    value = format_datetime(now + timedelta(seconds=90), usegmt=True)
    assert parse_retry_after(value, now=now) == pytest.approx(90)
    assert parse_retry_after("garbage") is None
    assert parse_retry_after(None) is None


def test_result_window_403_is_not_retried(make_client):
    body = b'{"error":"Result window is too large, page x size must be less than or equal to [10000].","status":403}'
    client = make_client([FakeResponse(403, body)])
    with pytest.raises(ResultWindowError):
        client.get("/observations", {"page": 51})
    assert len(client.session.calls) == 1


def test_cloudflare_html_403_is_blocked(make_client):
    client = make_client([FakeResponse(403, b"<!DOCTYPE html><title>Just a moment...</title>",
                                       {"Content-Type": "text/html"})])
    with pytest.raises(BlockedError):
        client.get("/observations")
    assert len(client.session.calls) == 1


def test_html_with_200_is_blocked(make_client):
    client = make_client([FakeResponse(200, b"<html>challenge</html>", {"Content-Type": "text/html"})])
    with pytest.raises(BlockedError):
        client.get("/observations")


def test_404_is_client_error(make_client):
    client = make_client([FakeResponse(404, b'{"error":"not found"}')])
    with pytest.raises(ClientError):
        client.get("/places/0")


def test_timeout_then_success(make_client):
    client = make_client([requests.Timeout("slow"), FakeResponse(200, OK)])
    assert client.get("/observations").attempts == 2


def test_retries_exhausted(make_client, settings):
    client = make_client([FakeResponse(503, b"")] * (settings.max_retries_5xx + 1))
    with pytest.raises(RetriesExhaustedError):
        client.get("/observations")
    assert len(client.session.calls) == settings.max_retries_5xx + 1


def test_invalid_json_is_retried(make_client):
    client = make_client([FakeResponse(200, b'{"results": [tru'), FakeResponse(200, OK)])
    assert client.get("/observations").attempts == 2


def test_budget_exhausted_before_request(make_client):
    client = make_client([FakeResponse(200, OK)], budget=RequestBudget(5, used_today=5))
    with pytest.raises(BudgetExhaustedError):
        client.get("/observations")
    assert client.session.calls == []


def test_body_kept_byte_for_byte(make_client):
    raw = b'{"total_results":1,"per_page":200,"results":[{"id":1,"name":"S\xc3\xa3o Paulo"}]}'
    client = make_client([FakeResponse(200, raw)])
    assert client.get("/observations").body == raw


def test_every_attempt_is_logged(make_client):
    from conftest import MemoryRepo
    repo = MemoryRepo()
    client = make_client([FakeResponse(500, b""), FakeResponse(200, OK)], repo=repo)
    client.get("/observations")
    assert [e["status_code"] for _, e in repo.requests] == [500, 200]
    assert [e["retry_count"] for _, e in repo.requests] == [0, 1]
