"""
Keeping the night's prices, against Postgres: whose games are priced and until
when, which prices are stored, and what the Model page then shows. The engine
is a stand-in that prices everyone at what the test says; the season is made up.

SAS play DEN at 8:00 PM ET on Dec 22 and LAL play MIA at 10:30 PM; Dec 23 has
no game.
"""

from __future__ import annotations

import threading
from datetime import date, datetime, time, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from metrics_client import recording

from api.v1 import night_prices as route
from core.settings import settings
from db.base import db
from cv_core.db.models.nba import PlayerProjection
from db.models.nba import ModelScore, NightPrice
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.players import Player
from services import model_scores, night_prices
from services.projection_shapes import LINE_KEYS, season_start
from tests.features_fakes import StandIn

pytestmark = pytest.mark.integration

SEASON = settings.nba_season
YEAR = season_start(SEASON)
NIGHT = date(YEAR, 12, 22)
WEMBY, JOKIC, LUKA, IDLE = 1641705, 203999, 1629029, 7
TEAMS = {WEMBY: "SAS", JOKIC: "DEN", LUKA: "LAL", IDLE: "BOS"}
AUTH = {"Authorization": f"Bearer {settings.pipeline_api_token.get_secret_value()}"}


def _at(hour: int, minute: int = 0, day: int = 22) -> datetime:
    """A time in UTC; Eastern is five hours behind."""
    return datetime(YEAR, 12, day, hour, minute, tzinfo=timezone.utc)


MORNING, BETWEEN, LATE = _at(13), _at(2, day=23), _at(4, day=23)      # 8 AM, 9 PM and 11 PM ET


@pytest.fixture(scope="module", autouse=True)
def tables(integration_db):
    db.create_tables([PlayerProjection, ModelScore, NightPrice], safe=True)
    yield
    db.drop_tables([ModelScore, NightPrice])


@pytest.fixture(autouse=True)
def season(clean_integration_tables):
    db.execute_sql("TRUNCATE nba.player_projections, nba.model_scores, nba.night_prices RESTART IDENTITY CASCADE")
    for pid, name in ((WEMBY, "Victor Wembanyama"), (JOKIC, "Nikola Jokic"), (LUKA, "Luka Doncic"), (IDLE, "Idle")):
        Player.create(id=pid, name=name, name_normalized=name.lower())
    for n, (home, away, tip) in enumerate((("SAS", "DEN", time(20)), ("LAL", "MIA", time(22, 30)))):
        Game.create(game_id=f"002{YEAR % 100:02d}{n:05d}", game_date=NIGHT, season=SEASON, home_team=home, away_team=away,
                    status="scheduled", start_time_et=tip)


def _project(day: date = NIGHT) -> None:
    for pid, team in TEAMS.items():
        PlayerProjection.create(player=pid, season=SEASON, source="cv_live", as_of_date=day, projected_gp=50, min=30,
                                **dict.fromkeys(LINE_KEYS, 1.0), raw={"team": team})


class Engine(StandIn):
    """Prices everyone asked for at `pts` points and `chance`."""

    def __init__(self):
        super().__init__()
        self.pts, self.chance = {}, {}

    def answer(self, route, body):
        line = dict.fromkeys(LINE_KEYS, 0.0)
        return {
            "state": {"version": len(self.asked), "as_of": body["start"], "built_at": f"{body['start']}T12:00:00Z",
                      "stored_run": None, "basis": "rerun", "morning": None},
            "players": [
                {"player_id": pid, "team": TEAMS[pid], "window": None, "nights": [
                    {"date": body["start"], "opponent": None, "status": None, "chance": self.chance.get(pid, 0.9),
                     "minutes": 30.0, "line": {**line, "pts": self.pts.get(pid, 40.0)}}]}
                for pid in body["players"]
            ],
        }

    def players(self) -> list[list[int]]:
        """Who each question was about, and that it was about the night."""
        assert all(body["start"] == body["end"] == NIGHT.isoformat() for _path, body in self.asked)
        return [body["players"] for _path, body in self.asked]


@pytest.fixture
def engine(monkeypatch):
    stand_in = Engine()
    monkeypatch.setattr(route, "engine_client_from_settings", lambda: stand_in)
    return stand_in


@pytest.fixture
def signal(monkeypatch):
    """gofer's call, at a time of day: the answer's data, or the whole answer when it was refused."""
    app = FastAPI()
    app.include_router(route.router, prefix="/v1/internal")
    client = TestClient(app)

    def send(now: datetime):
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now

        monkeypatch.setattr(route, "datetime", Clock)
        answer = client.post("/v1/internal/night-prices", headers=AUTH)
        return answer.json()["data"] if answer.status_code == 200 else answer

    send.client = client
    return send


def _stored(pid: int) -> list[tuple]:
    return [(price.points, price.chance, price.state) for price in NightPrice.of(NIGHT).get(pid, [])]


def test_the_route_takes_the_pipeline_token(signal, engine):
    assert signal.client.post("/v1/internal/night-prices").status_code in (401, 403)
    assert engine.asked == []


def test_nothing_is_priced_before_the_mornings_projection_is_stored(signal, engine):
    _project(NIGHT - timedelta(days=1))
    assert signal(MORNING) == {"game_date": NIGHT.isoformat(), "players": 0, "kept": 0, "rest_until": None}
    assert engine.asked == []


def test_whether_everyone_was_priced_is_recorded_and_stops_nothing(signal, engine):
    """The season here has one player a team, so its nights are short of prices."""
    with recording() as points:
        signal(MORNING)
        assert points == []                                        # nothing was asked, so nothing is missing
        _project()
        assert signal(MORNING)["kept"] == 3
    (point,) = points
    assert (point["metric"], point["outcome"], point["value"]) == ("night.prices", "failed", 3)
    assert point["detail"] == {"teams": ["DEN", "LAL", "MIA", "SAS"], "players": []}


def test_a_price_is_kept_first_and_then_only_when_it_has_moved(signal, engine):
    _project()
    assert signal(MORNING)["kept"] == 3
    assert engine.players() == [[JOKIC, LUKA, WEMBY]]         # in id order, and nobody without a game

    engine.pts = {WEMBY: 40.6, JOKIC: 41.0}
    engine.chance = {LUKA: 0.86}
    assert signal(_at(15))["kept"] == 1                            # a whole point moved, 0.6 and 4% did not
    engine.pts = {WEMBY: 41.2, JOKIC: 41.0}
    engine.chance = {LUKA: 0.85}
    assert signal(_at(16))["kept"] == 2                            # small moves add up from the price kept
    assert signal(_at(17))["kept"] == 0

    assert _stored(WEMBY) == [(40.0, 0.9, 1), (41.2, 0.9, 3)]
    assert _stored(JOKIC) == [(40.0, 0.9, 1), (41.0, 0.9, 2)]
    assert _stored(LUKA) == [(40.0, 0.9, 1), (40.0, 0.85, 3)]
    kept = NightPrice.of(NIGHT)[WEMBY][1]
    assert (kept.team, kept.priced_at, kept.line["pts"]) == ("SAS", _at(16), 41.2)


@pytest.mark.parametrize("last, now, kept", [(0.95, 0.90, 1), (0.90, 0.95, 1), (0.35, 0.30, 1), (0.95, 0.91, 0)])
def test_a_move_of_exactly_five_points_of_chance_is_kept(signal, engine, last, now, kept):
    _project()
    engine.chance = dict.fromkeys(TEAMS, last)
    signal(MORNING)
    engine.chance = {**engine.chance, WEMBY: now}
    assert signal(_at(15))["kept"] == kept


def test_overlapping_calls_keep_a_price_once(engine):
    """The second reads what is kept only once the first has committed."""
    night, kept = engine.night(NIGHT, (WEMBY,)), []

    def second():
        with db.connection_context():
            kept.append(night_prices.keep(NIGHT, night, _at(13, 1)))

    rival = threading.Thread(target=second, daemon=True)
    with db.atomic():
        assert night_prices.keep(NIGHT, night, MORNING) == 1
        rival.start()
        rival.join(0.5)
        assert rival.is_alive() and kept == []                     # it waits
    rival.join(10)
    assert kept == [0]
    assert _stored(WEMBY) == [(40.0, 0.9, 1)]


def test_a_player_is_priced_until_his_own_game_tips_off(signal, engine):
    _project()
    signal(MORNING)
    engine.pts = dict.fromkeys(TEAMS, 20.0)
    assert signal(BETWEEN)["kept"] == 1
    assert engine.players()[-1] == [LUKA]
    assert len(_stored(WEMBY)) == 1 and len(_stored(LUKA)) == 2

    # Every game has begun: the engine is left alone, and gofer until 3 AM ET
    assert signal(LATE) == {"game_date": NIGHT.isoformat(), "players": 0, "kept": 0,
                            "rest_until": f"{YEAR}-12-23T08:00:00Z"}
    assert len(engine.asked) == 2


def test_a_day_with_no_game_rests_and_a_game_with_no_tip_time_is_still_to_come(signal, engine):
    assert signal(_at(15, day=23))["rest_until"] == f"{YEAR}-12-24T08:00:00Z"
    Game.update(start_time_et=None).where(Game.home_team == "SAS").execute()
    assert night_prices.teams_to_play(NIGHT, LATE) == ["DEN", "SAS"]
    Game.update(status="in_progress").where(Game.home_team == "SAS").execute()
    assert night_prices.teams_to_play(NIGHT, LATE) == []


def test_an_engine_that_does_not_answer_is_a_failed_call(signal, engine):
    _project()
    engine.down = "features_timeout"
    answer = signal(MORNING)
    assert answer.status_code == 503 and "features_timeout" in answer.json()["detail"]
    assert NightPrice.select().count() == 0


def test_the_page_shows_every_price_beside_what_he_did(signal, engine):
    _project()
    signal(MORNING)
    engine.pts = {WEMBY: 60.0}
    signal(_at(22))
    said = [(WEMBY, "SAS", 40.0, 38.0), (JOKIC, "DEN", 40.0, 30.0), (LUKA, "LAL", 40.0, None), (IDLE, "BOS", 12.0, None)]
    ModelScore.create(game_date=NIGHT, days_ahead=0, season=SEASON, version="v1", players=4, played=2, score={}, nights=[
        {"player_id": pid, "team": team, "chance": 0.9, "minutes": 30.0, "points": points,
         "had_minutes": None if had is None else 33.0, "had_points": had} for pid, team, points, had in said])

    players = model_scores.build_night(NIGHT).players
    # Wemby's morning was 2 off, his last price 22: the last one is what he is listed by
    assert [(p.name, [price.points for price in p.prices]) for p in players] == [
        ("Victor Wembanyama", [40.0, 60.0]), ("Nikola Jokic", [40.0]), ("Idle", [12.0]), ("Luka Doncic", [40.0])]
    assert [price.at for price in players[0].prices] == [MORNING, _at(22)]
    assert players[2].prices[0].at is None                          # none kept: the morning's stored line
