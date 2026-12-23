"""
/v1/dashboard/model: token-gated, the window and the days ahead passed through
and bounded, a night nobody scored a 404, and the ideas a 503 when the engine
can't be asked. The services are stubbed; their arithmetic is held in
tests/unit/test_model_scores.py and test_model_ideas.py, and the reads in
tests/integration/test_model_score_pipeline.py.
"""

import os
from datetime import date, datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import model_scores as model_scores_api
from schemas.model_ideas import ModelIdea, ModelIdeas
from schemas.model_scores import ModelNightDetail, ModelNightPlayer, ModelPrice
from services import model_ideas, model_scores
from tests.unit.test_model_scores import _night

pytestmark = pytest.mark.api

_AUTH = {"Authorization": f"Bearer {os.environ.get('PIPELINE_API_TOKEN', 'test-token')}"}
PATH = "/v1/dashboard/model"
NIGHT = date(2026, 12, 20)
NOW = datetime(2026, 12, 21, 11, 0, tzinfo=timezone.utc)


@pytest.fixture
def client(monkeypatch):
    test_client = TestClient(FastAPI())
    test_client.calls = []
    test_client.nights = [_night(i, lean=1.0) for i in range(12)]

    async def direct(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    def scorecard(days, ahead):
        test_client.calls.append((days, ahead))
        nights = test_client.nights
        return model_scores.scorecard(nights, nights, "2026-27", days, ahead, NOW)

    def night(game_date):
        if game_date != NIGHT:
            return None
        return ModelNightDetail(game_date=NIGHT, version="v1", previous=None, next=None, players=[
            ModelNightPlayer(player_id=1641705, name="Victor Wembanyama", team="SAS", chance=0.9, minutes=32.4,
                             points=50.1, had_minutes=35.0, had_points=61.0, prices=[
                                 ModelPrice(at=NOW, chance=0.9, minutes=32.4, points=50.1)]),
            ModelNightPlayer(player_id=1642264, name="Stephon Castle", team="SAS", chance=0.6, minutes=28.0,
                             points=27.0, had_minutes=None, had_points=None, prices=[
                                 ModelPrice(at=None, chance=0.6, minutes=28.0, points=27.0)]),
        ])

    monkeypatch.setattr(model_scores_api, "run_in_db_thread", direct)
    monkeypatch.setattr(model_scores, "build_scorecard", scorecard)
    monkeypatch.setattr(model_scores, "build_night", night)
    test_client.app.include_router(model_scores_api.router, prefix="/v1")
    return test_client


def test_needs_the_pipeline_token(client):
    assert client.get(PATH).status_code in (401, 403)
    assert client.get(f"{PATH}/nights/{NIGHT}").status_code in (401, 403)
    assert client.calls == []


def test_a_stretch_of_nights(client):
    res = client.get(PATH, params={"days": 7, "ahead": 28}, headers=_AUTH)
    assert res.status_code == 200 and client.calls == [(7, 28)]
    body = res.json()
    assert body["message"] == "700 lines over 7 nights"
    assert body["data"]["points"]["lean"] == pytest.approx(1.0)
    assert [f["key"] for f in body["data"]["findings"]] == ["points_high"]


def test_the_whole_season_tonight_s_lines_unless_asked(client):
    assert client.get(PATH, headers=_AUTH).json()["data"]["nights"] == 12
    assert client.calls == [(None, 0)]


@pytest.mark.parametrize("params", [{"days": 0}, {"days": 500}, {"ahead": 3}, {"ahead": -7}])
def test_a_window_nobody_keeps_is_refused(client, params):
    assert client.get(PATH, params=params, headers=_AUTH).status_code == 422
    assert client.calls == []


def test_before_any_night_is_scored(client):
    client.nights = []
    body = client.get(PATH, headers=_AUTH).json()
    assert body["message"] == "No night has been scored yet" and body["data"]["available"] is False


def test_one_night_player_by_player(client):
    body = client.get(f"{PATH}/nights/{NIGHT}", headers=_AUTH).json()
    assert body["message"] == "1 played of 2"
    assert body["data"]["players"][0]["name"] == "Victor Wembanyama"
    assert client.get(f"{PATH}/nights/2026-12-19", headers=_AUTH).status_code == 404
    assert client.get(f"{PATH}/nights/tonight", headers=_AUTH).status_code == 422


def test_the_ideas_are_the_engines(client, monkeypatch):
    found = ModelIdeas(model="live-1", earlier=[], ideas=[
        ModelIdea(id="recent-minutes", name="Lean on his last few games", why="They say more about tonight.", kind="new",
                  since=None, aim="points", needs=None, runs=[]),
    ])
    monkeypatch.setattr(model_ideas, "ask", lambda: (found, None))
    assert client.get(f"{PATH}/ideas").status_code in (401, 403)
    res = client.get(f"{PATH}/ideas", headers=_AUTH)
    assert res.status_code == 200 and res.json()["message"] == "1 ideas, 0 runs"
    assert res.json()["data"]["ideas"][0]["id"] == "recent-minutes"


def test_no_ideas_when_the_engine_cannot_be_asked(client, monkeypatch):
    monkeypatch.setattr(model_ideas, "ask", lambda: (None, "features_unreachable"))
    res = client.get(f"{PATH}/ideas", headers=_AUTH)
    assert res.status_code == 503 and "features_unreachable" in res.json()["detail"]
