"""
/v1/dashboard/model: behind the sign-in, the window and the days ahead passed through
and bounded, a night nobody scored a 404, the lines by season, night and player,
the chance behind each injury status, the ideas a 503 when the engine can't be
asked, a version adopted or dropped with the engine told. The services are stubbed; their arithmetic is held in
tests/unit/test_model_scores.py, test_model_lines.py and test_model_ideas.py, and the reads in
tests/integration/test_model_score_pipeline.py, test_model_versions.py and
test_live_projection_pipeline.py (the chances by status).
"""

from datetime import date, datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import model_scores as model_scores_api
from schemas.model_ideas import ModelIdea, ModelIdeas
from schemas.model_lines import LineNightDetail, LinePlayer, LinePlayerDetail, LinePlayerNight, LineSeason
from schemas.model_scores import ModelNightDetail, ModelNightPlayer, ModelPrice
from schemas.model_status import ModelStatusChance, ModelStatusChances, ModelStatusRole
from schemas.model_versions import ModelVersions
from services.facts import model_ideas, model_scores, model_versions, status_chances
from services.pages import model_lines
from tests.dashboard_sign_in import signed_in
from tests.unit.test_model_scores import _night

pytestmark = pytest.mark.api

_AUTH = signed_in()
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


@pytest.fixture
def lines(client, monkeypatch):
    him = {"team": "SAS", "chance": 0.9, "projected": [66.5, 32.0], "actual": [42.0, 33.0]}
    empty = LineSeason(season="2026-27", figures=["points", "min"], steps=[], nights=[], players=[], findings=[],
                       finding_days=28)
    client.season = empty
    monkeypatch.setattr(model_lines, "live_ideas", lambda: ["an idea"])
    monkeypatch.setattr(model_lines, "season", lambda ideas: client.season if ideas == ["an idea"] else None)
    monkeypatch.setattr(model_lines, "night", lambda day: LineNightDetail(game_date=day, steps=["usual"], players=[
        LinePlayer(player_id=1641705, name="Victor Wembanyama", steps=[[65.2, 31.2]], **him)]) if day == NIGHT else None)
    monkeypatch.setattr(model_lines, "player", lambda pid: LinePlayerDetail(
        player_id=pid, name="Victor Wembanyama", team="SAS",
        nights=[LinePlayerNight(game_date=NIGHT, **him)]) if pid == 1641705 else None)
    return client


@pytest.mark.parametrize("path, message, nobody", [
    ("", "0 nights", None),
    (f"/nights/{NIGHT}", "1 players", "/nights/2026-12-24"),
    ("/players/1641705", "1 nights", "/players/7"),
])
def test_projected_against_actual(lines, path, message, nobody):
    assert lines.get(f"{PATH}/lines{path}").status_code in (401, 403)
    res = lines.get(f"{PATH}/lines{path}", headers=_AUTH)
    assert res.status_code == 200 and res.json()["message"] == message
    if nobody:
        assert lines.get(f"{PATH}/lines{nobody}", headers=_AUTH).status_code == 404


def test_no_lines_before_any_night_is_scored(lines):
    lines.season = None
    assert lines.get(f"{PATH}/lines", headers=_AUTH).status_code == 404


@pytest.mark.parametrize("fitted_on, message", [
    (NIGHT, "Fitted 2026-12-20"), (None, "No fit is in use: the chances are the ones set by hand")])
def test_the_chances_by_injury_status(client, monkeypatch, fitted_on, message):
    him = ModelStatusRole(chance=0.56, fitted=True, players=194, played=109)
    monkeypatch.setattr(status_chances, "build", lambda: ModelStatusChances(
        fitted_on=fitted_on, since=None, until=None, dates=33, test_players=673, brier_hand_set=0.299,
        brier_fitted=0.172, passed_over=None,
        statuses=[ModelStatusChance(status="questionable", hand_set=0.15, regulars=him, others=him)]))
    assert client.get(f"{PATH}/status-chances").status_code in (401, 403)
    res = client.get(f"{PATH}/status-chances", headers=_AUTH)
    assert res.status_code == 200 and res.json()["message"] == message
    assert res.json()["data"]["statuses"][0]["regulars"]["chance"] == 0.56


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


@pytest.fixture
def versions(client, monkeypatch):
    """The versions as the service would change them, and what the engine was told."""
    client.told, client.standing, client.taken = [], [2, 1], True

    async def poke(why):
        client.told.append(why)
        return client.taken

    def listing(file):
        return ModelVersions(file=file, in_force=client.standing[0], before=None, versions=[])

    def adopt(version_id, file):
        if version_id > 3:
            raise model_versions.NoSuchVersion(f"There is no version {version_id}")
        if version_id in client.standing:
            raise model_versions.NotNow(f"Version {version_id} is in force already")
        client.standing.insert(0, version_id)

    def drop(version_id, file):
        client.standing.remove(version_id)
        return client.standing[0] if client.standing[0] else None

    monkeypatch.setattr(model_versions, "engine_file", lambda: "live-1")
    for name, stub in (("listing", listing), ("adopt", adopt), ("drop", drop)):
        monkeypatch.setattr(model_versions, name, stub)
    monkeypatch.setattr(model_scores_api, "poke_engine", poke)
    return client


def test_a_version_is_adopted_and_the_engine_told(versions):
    res = versions.post(f"{PATH}/versions/3/adopt", headers=_AUTH)
    assert res.status_code == 200 and versions.told == ["model version 3"]
    assert res.json()["message"].startswith("The engine prices from version 3. New prices")
    assert res.json()["data"]["in_force"] == 3
    # an engine that could not be told starts at its next build, and the answer says so
    versions.taken = False
    res = versions.post(f"{PATH}/versions/3/drop", headers=_AUTH)
    assert res.json()["message"].startswith("Back to version 2. The engine could not be told")
    versions.standing = [2, None]
    res = versions.post(f"{PATH}/versions/2/drop", headers=_AUTH)
    assert res.json()["message"].startswith("Back to the numbers the engine carries")


def test_a_version_that_can_t_be_adopted_tells_the_engine_nothing(versions):
    assert versions.post(f"{PATH}/versions/9/adopt", headers=_AUTH).status_code == 404
    res = versions.post(f"{PATH}/versions/2/adopt", headers=_AUTH)
    assert res.status_code == 409 and "in force already" in res.json()["detail"]
    assert versions.post(f"{PATH}/versions/3/adopt").status_code in (401, 403)
    assert versions.told == [] and versions.standing == [2, 1]


def test_the_versions_without_the_engine_are_a_503(versions, monkeypatch):
    assert versions.get(f"{PATH}/versions", headers=_AUTH).json()["data"]["file"] == "live-1"

    def silent():
        raise model_versions.EngineSilent("features_timeout")

    monkeypatch.setattr(model_versions, "engine_file", silent)
    for method, path in (("GET", "versions"), ("POST", "versions/3/adopt"), ("POST", "versions/2/drop")):
        res = versions.request(method, f"{PATH}/{path}", headers=_AUTH)
        assert res.status_code == 503 and "features_timeout" in res.json()["detail"]
    assert versions.standing == [2, 1]
