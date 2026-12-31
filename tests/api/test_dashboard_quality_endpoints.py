"""
GET /v1/dashboard/quality and /v1/dashboard/players: what the checks are, and who the rows they found are about. How the
checks went is moxie's to say, and the page asks it (api/v1/measured.py).
"""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.v1 import dashboard
from services.checks.data_quality_service import CORE_SQL_CHECKS
from tests.dashboard_sign_in import signed_in

_AUTH = signed_in()


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(dashboard.router, prefix="/v1")
    return TestClient(app)


@pytest.mark.api
@pytest.mark.parametrize("path", ["/v1/dashboard/quality", "/v1/dashboard/players?ids=1641705"])
def test_they_ask_for_the_sign_in(path) -> None:
    assert _client().get(path).status_code in (401, 403)


@pytest.mark.api
def test_every_check_as_it_is_defined() -> None:
    res = _client().get("/v1/dashboard/quality", headers=_AUTH)

    assert res.status_code == 200
    checks = res.json()["data"]
    assert [check["name"] for check in checks] == [check.name for check in CORE_SQL_CHECKS]
    # What it asserts, what it guards, the SQL.
    # Both writers of the table: the nightly pipeline and the game-history load.
    first = checks[0]
    assert first["table"] == "nba.player_game_stats" and first["pipelines"] == ["player_game_stats", "game_history"]
    assert first["sql"].startswith("SELECT") and first["failure_message"] and first["against"] == []
    assert {check["group"] for check in checks} == {"structural", "consistency", "timing"}
    # A consistency check names what it is compared against, and both sides' writers.
    paced = next(c for c in checks if c["name"] == "player_season_stats_games_keep_pace_with_game_log")
    assert (paced["table"], paced["against"]) == ("nba.player_season_stats", ["nba.player_game_stats"])
    assert paced["pipelines"] == ["player_season_stats", "player_game_stats", "game_history"]


@pytest.mark.api
def test_the_names_of_the_players_asked_for(monkeypatch) -> None:
    known = {1641705: "Victor Wembanyama"}
    monkeypatch.setattr(dashboard, "_player_names", lambda ids: {id: known[id] for id in ids if id in known})
    client = _client()
    res = client.get("/v1/dashboard/players?ids=1641705&ids=7", headers=_AUTH)
    assert (res.status_code, res.json()["data"]) == (200, {"1641705": "Victor Wembanyama"})
    assert client.get("/v1/dashboard/players", headers=_AUTH).status_code == 422
