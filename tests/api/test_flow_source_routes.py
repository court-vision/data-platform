"""The routes of the sources' and the leagues' steps (api/v1/flows.py): which one in the path, the look in the body, the answer whole."""

import os
from datetime import datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import flows
from schemas.flows import Heard, Look, LookAnswer

pytestmark = pytest.mark.api

BASE = "/v1/internal/flows"
AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}


@pytest.fixture
def client(monkeypatch):
    app = FastAPI()
    app.include_router(flows.router, prefix="/v1/internal")
    client = TestClient(app)
    client.asked = []

    async def look(*asked):
        client.asked.append(asked)
        return LookAnswer(did="news_feed: success", timed=[], mark="42", heard=[Heard(team_id=5, verdicts=[], news=[42])])

    monkeypatch.setattr(flows.source_flow, "look", look)
    monkeypatch.setattr(flows.news_reader_flow, "look", look)
    monkeypatch.setattr(flows.league_flow, "look", look)
    return client


def test_a_source_is_looked_at_by_its_name_and_its_mark(client):
    res = client.post(f"{BASE}/sources/news/look", json={"mark": "41"}, headers=AUTH)
    assert res.status_code == 200 and client.asked == [("news", Look(mark="41"))]
    said = res.json()
    assert said["message"] == "news_feed: success"
    assert (said["data"]["mark"], said["data"]["heard"]) == ("42", [{"team_id": 5, "verdicts": [], "news": [42]}])


def test_the_news_reader_is_one(client):
    assert client.post(f"{BASE}/news-reader/look", json={}, headers=AUTH).status_code == 200
    assert client.asked == [(Look(),)]


def test_a_league_is_looked_at_by_its_id_and_until_when_somebody_has_it_open(client):
    res = client.post(f"{BASE}/leagues/3/look", json={"mark": "m", "open_until": "2026-12-25T01:00:00Z"}, headers=AUTH)
    assert res.status_code == 200 and client.asked == [(3, Look(mark="m", open_until=datetime(2026, 12, 25, 1, tzinfo=timezone.utc)))]


def test_a_source_there_isnt_and_a_call_without_the_token_are_refused(client):
    assert client.post(f"{BASE}/sources/weather/look", json={}, headers=AUTH).status_code == 422
    assert client.post(f"{BASE}/leagues/mine/look", json={}, headers=AUTH).status_code == 422
    for path in ("sources/news", "leagues/3"):
        assert client.post(f"{BASE}/{path}/look", json={}).status_code in (401, 403)
    assert client.asked == []
