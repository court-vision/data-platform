"""Baseball's pipeline on the real tables (pipelines/mlb_facts.py, services/facts/mlb_store.py): what an hour's run changes, and what it leaves alone."""

import asyncio
import json
from datetime import date, datetime, timedelta, timezone

import pytest
from freezegun import freeze_time

from cv_core.db.models.mlb import DraftMarket, Game, Player, PlayerGame, Projection, Starter
from cv_core.db.models.mlb.games import FINAL, OFF, ON, TO_COME
from db.base import db
from pipelines import mlb_facts, run_pipeline
from sources import espn_mlb
from sources.espn_mlb import EspnMlbExtractor
from services.facts.transformers import mlb
from schemas.common import ApiStatus
from services.facts import mlb_store
from tests.unit.test_mlb_transforms import DET, FIRST_PITCH, OHTANI, SKUBAL, espn_game, player, pro_teams, split

pytestmark = pytest.mark.integration

TABLES = [Player, Game, Starter, PlayerGame, Projection, DraftMarket]
TONIGHT, TOMORROW = 1, 2
AFTERNOON = datetime(2026, 6, 1, 18, tzinfo=timezone.utc)
AT_BAT = {"81": 1.0, "0": 4.0, "1": 2.0}
#: What ESPN still says of a game in April, when it says nothing of the ones ahead
PAST_WORDS = {99: {"starterStatus": "PROBABLE", "lineupOrder": None}}


def _empty():
    for table in TABLES:
        table.delete().execute()


class Espn:
    """ESPN's fantasy API as it stands on an afternoon of June 2026. A test changes what it says between runs."""

    def __init__(self) -> None:
        self.season, self.asked = 2026, []
        self.games = {TONIGHT: espn_game(TONIGHT), TOMORROW: espn_game(TOMORROW, FIRST_PITCH + timedelta(days=1), 70)}
        self.lines: dict[tuple[int, int], dict] = {}
        self.starts = {TONIGHT: {"starterStatus": "PROBABLE", "lineupOrder": None}}
        self.projected = {OHTANI: {"81": 100.0}, SKUBAL: {"33": 20.0}}
        self.ranks = {OHTANI: 1, SKUBAL: 4}
        self.listed = {OHTANI: {}, SKUBAL: {"position": 1, "team": DET}}

    def get(self, url, params=None, headers=None):
        if "view" not in (params or {}):
            return {"currentSeason": {"id": self.season, "currentScoringPeriod": {"id": 69}}}
        if params["view"] == "proTeamSchedules_wl":
            return {"settings": {"proTeams": pro_teams(*self.games.values())}}
        asked = json.loads(headers["X-Fantasy-Filter"])["players"]
        self.asked.append(asked)
        everybody = [self._player(player_id) for player_id in self.listed]
        return {"players": [{"player": p} for p in everybody[asked.get("offset", 0):][:asked["limit"]]]}

    def _player(self, player_id):
        more = self.listed[player_id]
        lines = [split(0, 5, line, game_id=game_id, team=more.get("team", 19)) for (who, game_id), line in self.lines.items() if who == player_id]
        starts = {"proGamePlayerDetail": {str(g): said for g, said in self.starts.items()}} if player_id == SKUBAL else {}
        lists = {"draftRanksByRankType": {"STANDARD": {"rank": self.ranks[player_id], "auctionValue": 50}}} if player_id in self.ranks else {}
        return player(player_id, split(1, 0, self.projected.get(player_id, {})), *lines, **more, **starts, **lists)

    @staticmethod
    def run(at=AFTERNOON, **options) -> int:
        with freeze_time(at):
            result = asyncio.run(run_pipeline("mlb_facts", options=options))
        db.connect(reuse_if_open=True)
        assert result.status == ApiStatus.SUCCESS, result.error
        return result.records_processed


@pytest.fixture
def espn(integration_db, monkeypatch):
    _empty()
    state = Espn()
    monkeypatch.setattr(mlb_facts, "FEWEST_PLAYERS", 1)
    monkeypatch.setattr(mlb_store, "FEWEST_GAMES", 1)
    monkeypatch.setattr(EspnMlbExtractor, "_get", lambda self, *args, **kwargs: state.get(*args, **kwargs))
    yield state
    _empty()


def said_of_tonight() -> list:
    return [row.status for row in Starter.select().where(Starter.game_id == TONIGHT).order_by(Starter.said_at)]


def test_an_afternoon_before_the_game(espn):
    assert espn.run() == 9                                  # two players, two games, a starter, two projections and two ranks
    skubal, game = Player.get_by_id(SKUBAL), Game.get_by_id(TONIGHT)
    assert (skubal.position, skubal.team, skubal.eligible_slots) == ("SP", "DET", [11, 12, 16, 17])
    assert (game.day, game.starts_at, game.status) == (date(2026, 6, 1), FIRST_PITCH, TO_COME)
    assert Projection.get(Projection.player_id == SKUBAL).line == {"gs": 20}
    assert espn.run(AFTERNOON + timedelta(hours=1)) == 0    # nothing new, nothing written


def test_a_night_from_its_first_line_to_the_morning_after(espn):
    espn.run()
    espn.lines[OHTANI, TONIGHT] = {"81": 1.0, "0": 1.0}
    espn.run(FIRST_PITCH + timedelta(hours=1))
    assert (Game.get_by_id(TONIGHT).status, PlayerGame.get().line) == (ON, {"g": 1, "ab": 1, "on_base_pa": 1})
    espn.lines[OHTANI, TONIGHT] = AT_BAT
    espn.lines[SKUBAL, TONIGHT] = {}                        # he was named, and sat it out
    espn.run(FIRST_PITCH + timedelta(hours=9))
    assert (Game.get_by_id(TONIGHT).status, Game.get_by_id(TOMORROW).status) == (FINAL, TO_COME)
    row = PlayerGame.get()
    assert (row.player_id, row.day, row.team, row.line["h"]) == (OHTANI, date(2026, 6, 1), "LAD", 2)


def test_a_line_that_espn_empties_is_taken_away(espn):
    espn.lines = {(OHTANI, TONIGHT): AT_BAT, (SKUBAL, TONIGHT): {"32": 1.0, "34": 3.0}}
    espn.run(FIRST_PITCH + timedelta(hours=9))
    espn.lines[SKUBAL, TONIGHT] = {}
    assert espn.run(FIRST_PITCH + timedelta(hours=10)) == 1
    assert [row.player_id for row in PlayerGame.select()] == [OHTANI]


def test_who_starts_is_kept_each_time_espn_changes_its_mind(espn):
    espn.run()
    espn.starts[TONIGHT] = {"starterStatus": "NOTSTARTING", "lineupOrder": None}
    espn.run(AFTERNOON + timedelta(hours=1))
    espn.starts = PAST_WORDS
    espn.run(AFTERNOON + timedelta(hours=2))
    assert espn.run(AFTERNOON + timedelta(hours=3)) == 0
    assert said_of_tonight() == ["PROBABLE", "NOTSTARTING", None]
    assert [(row.game_id, row.status) for row in Starter.latest()] == [(TONIGHT, None)]


def test_once_a_game_has_begun_silence_takes_nobody_off_the_mound(espn):
    espn.run()
    espn.starts = PAST_WORDS
    espn.run(FIRST_PITCH + timedelta(hours=1))
    assert said_of_tonight() == ["PROBABLE"]
    espn.starts = {TONIGHT: {"starterStatus": "NOTSTARTING", "lineupOrder": None}}
    espn.run(FIRST_PITCH + timedelta(hours=7))              # long over: what ESPN says now is not what it said before it
    assert said_of_tonight() == ["PROBABLE"]


def test_an_answer_without_what_espn_says_of_anybody_takes_nothing_back(espn):
    espn.run()
    espn.starts, espn.projected = {}, {}
    with pytest.raises(AssertionError, match="no projection of anybody"):
        espn.run(AFTERNOON + timedelta(days=1))
    assert said_of_tonight() == ["PROBABLE"]
    assert all(row.line for row in Projection.select())


def test_a_game_nobody_played_and_one_of_a_day_we_missed(espn, monkeypatch):
    monkeypatch.setattr(mlb, "EVERYBODY", 2)
    espn.run()
    espn.lines = {(OHTANI, TONIGHT): {}, (SKUBAL, TONIGHT): {}}
    espn.run(FIRST_PITCH + timedelta(hours=25))
    assert Game.get_by_id(TONIGHT).status == OFF
    espn.lines = {}                                         # their last games are others by now, and we never read tomorrow's
    espn.run(FIRST_PITCH + timedelta(days=9))
    assert (Game.get_by_id(TONIGHT).status, Game.get_by_id(TOMORROW).status) == (OFF, ON)
    espn.lines = {(OHTANI, TONIGHT): {}, (SKUBAL, TONIGHT): {}, (OHTANI, TOMORROW): AT_BAT, (SKUBAL, TOMORROW): {}}
    espn.run(FIRST_PITCH + timedelta(days=9), seasons=[2026])
    assert (Game.get_by_id(TONIGHT).status, Game.get_by_id(TOMORROW).status) == (OFF, FINAL)


def test_a_projection_is_kept_on_the_days_it_changes(espn):
    espn.run()
    espn.projected[OHTANI] = {"81": 99.0}
    espn.run(AFTERNOON + timedelta(hours=1))                # the same day: its last word
    espn.run(AFTERNOON + timedelta(days=1))
    del espn.projected[OHTANI]
    night = datetime(2026, 6, 4, 6, tzinfo=timezone.utc)    # 2 AM in New York: ESPN's day is still the 3rd
    espn.run(night)
    rows = Projection.select().where(Projection.player_id == OHTANI).order_by(Projection.day)
    assert [(row.day, row.line) for row in rows] == [(date(2026, 6, 1), {"g": 99}), (date(2026, 6, 3), {})]
    assert Projection.select().where(Projection.player_id == SKUBAL).count() == 1


def test_the_draft_list_is_kept_on_the_days_it_changes(espn):
    def on(day: int) -> dict:
        return {row.player_id: row.overall_rank for row in DraftMarket.on(date(2026, 6, day))}

    espn.run()
    espn.ranks = {OHTANI: 2, SKUBAL: 4}
    espn.run(AFTERNOON + timedelta(days=1))
    del espn.listed[SKUBAL]
    espn.run(AFTERNOON + timedelta(days=2))
    espn.ranks = {}                                         # an answer without its lists
    assert espn.run(AFTERNOON + timedelta(days=3)) == 0
    assert (on(1), on(2), on(4)) == ({OHTANI: 1, SKUBAL: 4}, {OHTANI: 2, SKUBAL: 4}, {OHTANI: 2, SKUBAL: None})
    assert DraftMarket.select().count() == 4


def test_a_season_that_ended_last_year_projects_nothing(espn):
    espn.run(datetime(2027, 1, 5, 18, tzinfo=timezone.utc))
    assert Player.select().count() == 2 and Projection.select().count() == DraftMarket.select().count() == 0


def test_a_game_that_is_gone_from_the_schedule_is_off(espn, monkeypatch):
    espn.run()
    espn.games = {3: espn_game(3, FIRST_PITCH + timedelta(days=1), 70)}
    monkeypatch.setattr(mlb_store, "FEWEST_GAMES", 2)       # one game isn't the whole schedule
    espn.run()
    assert Game.get_by_id(TONIGHT).status == TO_COME
    monkeypatch.setattr(mlb_store, "FEWEST_GAMES", 1)
    espn.run()
    assert {game.id: game.status for game in Game.select()} == {TONIGHT: OFF, TOMORROW: OFF, 3: TO_COME}


def test_somebody_espn_lets_go_and_a_list_too_short_to_go_by(espn, monkeypatch):
    espn.run()
    del espn.listed[SKUBAL]
    monkeypatch.setattr(mlb_facts, "FEWEST_PLAYERS", 2)
    with pytest.raises(AssertionError, match="can't be all of them"):
        espn.run()
    assert Player.get_by_id(SKUBAL).team == "DET"
    monkeypatch.setattr(mlb_facts, "FEWEST_PLAYERS", 1)
    espn.run()
    assert (Player.get_by_id(SKUBAL).team, Player.get_by_id(SKUBAL).injury_status) == (None, None)


def test_a_whole_season_by_hand(espn, monkeypatch):
    """Every page of players, and nothing of how things stand today."""
    monkeypatch.setattr(espn_mlb, "PAGE", 1)
    espn.listed = {OHTANI: {}}
    espn.run()
    espn.listed = {OHTANI: {"team": DET}, SKUBAL: {"position": 1, "team": DET}}
    espn.lines = {(OHTANI, TONIGHT): AT_BAT, (SKUBAL, TOMORROW): {"32": 1.0, "33": 1.0}}
    espn.asked = []
    espn.run(FIRST_PITCH + timedelta(days=40), seasons=[2026])
    assert [asked["offset"] for asked in espn.asked] == [0, 1, 2]
    assert {(row.player_id, row.game_id) for row in PlayerGame.select()} == {(OHTANI, TONIGHT), (SKUBAL, TOMORROW)}
    assert {game.status for game in Game.select()} == {FINAL}
    # who is there keeps his team of today, and one ESPN doesn't list today is on none
    assert {p.id: p.team for p in Player.select()} == {OHTANI: "LAD", SKUBAL: None}
    assert (Projection.select().count(), Starter.select().count()) == (1, 0)
