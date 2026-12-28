"""/v1/dashboard/website: token-gated, the window passed through, and an honest message while there are no tables. The
service is stubbed; its SQL runs in tests/integration."""

import os
from datetime import date

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import website
from schemas.website import WebsiteDay, WebsiteOverview

pytestmark = pytest.mark.api

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}
_URL = "/v1/dashboard/website"


@pytest.fixture
def client(monkeypatch):
    async def direct(fn, *args):
        return fn(*args)

    def overview(window):
        client.asked.append(window)
        return WebsiteOverview(window=window, since=date(2026, 12, 27), until=date(2026, 12, 28), points_since=date(2026, 12, 27),
                               available=client.available, days=[WebsiteDay(day=date(2026, 12, d), visitors=d) for d in (27, 28)])

    monkeypatch.setattr(website, "run_in_db_thread", direct)
    monkeypatch.setattr(website, "build_website", overview)
    app = FastAPI()
    app.include_router(website.router, prefix="/v1")
    client = TestClient(app)
    client.asked, client.available = [], True
    return client


def test_it_needs_the_token(client):
    assert client.get(_URL).status_code in (401, 403) and client.asked == []


def test_thirty_days_unless_asked(client):
    assert client.get(_URL, headers=_AUTH).json()["message"] == "55 visitors in 30d, each counted once a day"
    client.get(f"{_URL}?window=90d", headers=_AUTH)
    assert client.asked == ["30d", "90d"]
    assert client.get(f"{_URL}?window=1h", headers=_AUTH).status_code == 422


def test_before_the_tables_are_there(client):
    client.available = False
    assert "No metrics yet" in client.get(_URL, headers=_AUTH).json()["message"]
