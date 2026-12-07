"""
/v1/dashboard/availability/news-claims: token-gated, `days` passed through and
bounded, and a message that says what was graded. The service is stubbed; its
reads run in tests/integration/test_news_claims_scorecard_reads.py.
"""

import os
from datetime import date, datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import availability
from schemas.news_claims import NewsClaimsScorecard, NewsClaimTally
from services.news_claims_scorecard import summarize

pytestmark = pytest.mark.api

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}
PATH = "/v1/dashboard/availability/news-claims"


def _scorecard(days: int, available: bool) -> NewsClaimsScorecard:
    summary = summarize([], [], month_cap_usd=2.0)
    if available:
        summary = summary.model_copy(update={
            "readings": 40, "claims": 23, "jev": NewsClaimTally(read=23, right=12, wrong=1, open=4, pending=6),
        })
    return NewsClaimsScorecard(
        days=days, since=date(2026, 11, 30), until=date(2026, 12, 6),
        generated_at=datetime(2026, 12, 6, 11, 0, tzinfo=timezone.utc), available=available,
        summary=summary, calls=[], calls_limit=1000,
    )


@pytest.fixture
def client(monkeypatch):
    test_client = TestClient(FastAPI())
    test_client.calls = []
    test_client.available = True

    async def direct(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    def build(days):
        test_client.calls.append(days)
        return _scorecard(days, test_client.available)

    monkeypatch.setattr(availability, "run_in_db_thread", direct)
    monkeypatch.setattr(availability, "build_news_claims_scorecard", build)
    test_client.app.include_router(availability.router, prefix="/v1")
    return test_client


def test_needs_the_pipeline_token(client):
    assert client.get(PATH).status_code in (401, 403)


def test_defaults_to_a_week_and_says_what_was_graded(client):
    response = client.get(PATH, headers=_AUTH)

    assert response.status_code == 200
    body = response.json()
    assert body["message"] == "23 claims in 40 readings: 12 right and 1 wrong so far"
    assert body["data"]["summary"]["jev"]["open"] == 4
    assert [row["agreement"] for row in body["data"]["summary"]["agreements"]] == [
        "same", "differ", "jev_only", "resolver_only", "neither",
    ]
    assert client.calls == [7]


def test_days_is_bounded(client):
    assert client.get(PATH, params={"days": 0}, headers=_AUTH).status_code == 422
    assert client.get(PATH, params={"days": 31}, headers=_AUTH).status_code == 422
    assert client.get(PATH, params={"days": 30}, headers=_AUTH).status_code == 200
    assert client.calls == [30]


def test_no_readings_says_so(client):
    client.available = False

    body = client.get(PATH, params={"days": 1}, headers=_AUTH).json()

    assert body["message"] == "No news readings about the last 1 day"
    assert body["data"]["available"] is False
