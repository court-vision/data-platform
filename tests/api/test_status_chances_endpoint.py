"""
/v1/dashboard/availability/status-chances: token-gated, `days` passed through
and bounded, and a message that says whether the fitted table beat the fixed
one. The service is stubbed; its reads run in
tests/integration/test_status_chances_reads.py.
"""

import os
from datetime import date, datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import availability
from services import status_chances
from services.status_chances import Sample, summarize

pytestmark = pytest.mark.api

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}
PATH = "/v1/dashboard/availability/status-chances"
DAY = date(2026, 12, 1)


def _chances(days: int, available: bool, gate_met: bool, dates: int = 2) -> status_chances.StatusChances:
    graded = [Sample(DAY + timedelta(days=i), "questionable", True, True) for i in range(dates)] if available else []
    reads = [summarize(read, graded) for read in ("morning", "tip")]
    return status_chances.StatusChances(
        days=days, since=date(2026, 10, 13), until=date(2026, 12, 11),
        generated_at=datetime(2026, 12, 11, 11, 0, tzinfo=timezone.utc), available=available,
        dates=33 if available else 0, prior=4.0, role_days=60, role_games=3, role_minutes=15.0,
        reads=reads, gate_met=gate_met,
    )


@pytest.fixture
def client(monkeypatch):
    test_client = TestClient(FastAPI())
    test_client.calls = []
    test_client.available = True
    test_client.gate_met = True
    test_client.dates = 2

    async def direct(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    def build(days):
        test_client.calls.append(days)
        return _chances(days, test_client.available, test_client.gate_met, test_client.dates)

    monkeypatch.setattr(availability, "run_in_db_thread", direct)
    monkeypatch.setattr(status_chances, "build_status_chances", build)
    test_client.app.include_router(availability.router, prefix="/v1")
    return test_client


def test_needs_the_pipeline_token(client):
    assert client.get(PATH).status_code in (401, 403)


def test_defaults_to_sixty_days_and_says_whether_the_fit_won(client):
    response = client.get(PATH, headers=_AUTH)

    assert response.status_code == 200
    body = response.json()
    assert body["message"] == "Fitted on 33 dates: the fitted table beats the fixed one on held-out dates"
    assert [read["read"] for read in body["data"]["reads"]] == ["morning", "tip"]
    questionable = body["data"]["reads"][0]["statuses"][2]
    assert questionable["status"] == "questionable"
    assert questionable["fixed"] == 0.15
    assert questionable["regulars"]["played"] == 2
    assert client.calls == [60]


def test_a_lost_check_says_so(client):
    client.gate_met = False

    body = client.get(PATH, headers=_AUTH).json()

    assert body["message"] == "Fitted on 33 dates: the fitted table does not beat the fixed one on held-out dates"


def test_too_few_dates_to_hold_any_out_says_so(client):
    client.dates = 1

    body = client.get(PATH, headers=_AUTH).json()

    assert body["message"] == "Fitted on 33 dates: not enough dates yet to hold any out"


def test_days_is_bounded(client):
    assert client.get(PATH, params={"days": 0}, headers=_AUTH).status_code == 422
    assert client.get(PATH, params={"days": 121}, headers=_AUTH).status_code == 422
    assert client.get(PATH, params={"days": 120}, headers=_AUTH).status_code == 200
    assert client.calls == [120]


def test_nothing_graded_says_so(client):
    client.available = False

    body = client.get(PATH, params={"days": 7}, headers=_AUTH).json()

    assert body["message"] == "No graded players in the last 7 days"
