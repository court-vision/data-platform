"""
Which games gofer's clock reads and what it hears back (services/steps/live_games.py, api/v1/live_games.py), against
Postgres: the list, how each game stands, and a whole night through the read route with the NBA faked.
"""

from __future__ import annotations

import asyncio
from datetime import date, datetime, time, timedelta, timezone

import pytest
from freezegun import freeze_time

from api.v1 import live_games as routes
from core.settings import settings
from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.live_game_score_snapshots import LiveGameScoreSnapshot
from sources.nba_api import NBAApiExtractor
from services.steps import live_games
from sources import nba_cdn

pytestmark = pytest.mark.integration

NIGHT = date(2026, 3, 4)
NOON = datetime(2026, 3, 4, 13, 0, tzinfo=timezone.utc)      # 8 AM ET, when the clock asks for the day's list
EARLY, LATE, TOMORROW, LATER = "0022500901", "0022500902", "0022500911", "0022500921"
PRESEASON = "0012500031"
WEMBY = 1641705


def _utc(day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 3, day, hour, minute, tzinfo=timezone.utc)


def _game(game_id: str, day: date, at: time | None, home: str = "SAS", away: str = "DAL") -> None:
    Game.create(game_id=game_id, game_date=day, season="2025-26", home_team=home, away_team=away, start_time_et=at)


def _snapshot(game_id: str, status: int, day: date = NIGHT) -> None:
    LiveGameScoreSnapshot.create(game_id=game_id, game_date=day, home_team="SAS", away_team="DAL", home_score=0,
                                 away_score=0, game_status=status, captured_at=datetime(2026, 3, day.day, 23, 0))


@pytest.fixture
def slate(integration_db):
    _game(EARLY, NIGHT, time(19, 0))
    _game(LATE, NIGHT, time(22, 0), home="POR", away="LAL")
    _game(TOMORROW, date(2026, 3, 5), time(19, 30))
    _game(LATER, date(2026, 3, 6), time(20, 0))


@pytest.fixture(autouse=True)
def no_file(monkeypatch):
    """The NBA's schedule file isn't read unless a test says what is in it."""
    monkeypatch.setattr(settings, "live_stats_settle_minutes", 15)

    def unasked(*_args, **_kwargs):
        raise AssertionError("the schedule file was read")

    monkeypatch.setattr(nba_cdn, "fetch_league_schedule", unasked)


def _file(monkeypatch, *games: tuple[str, str, str | None]) -> list[str]:
    """The schedule file holds these games: id, Eastern tip as the file writes it, and the home team."""
    asked: list[str] = []

    def fetch(season):
        asked.append(season)
        return {"leagueSchedule": {"seasonYear": season, "gameDates": [{"games": [
            {"gameId": game_id, "gameDateTimeEst": tip, "homeTeam": {"teamTricode": home},
             "awayTeam": {"teamTricode": "DAL"}} for game_id, tip, home in games]}]}}

    monkeypatch.setattr(nba_cdn, "fetch_league_schedule", fetch)
    return asked


def _listed(now: datetime) -> list[tuple]:
    return [(game.game_id, game.starts_at, game.stands) for game in live_games.coming(now).games]


# ---- the list ------------------------------------------------------------------------------


def test_the_list_is_tonights_games_and_those_of_the_next_two_days_by_their_starts(slate):
    assert _listed(NOON) == [
        (EARLY, _utc(5, 0), "ahead"), (LATE, _utc(5, 3), "ahead"), (TOMORROW, _utc(6, 0, 30), "ahead"),
    ], "the game of the 6th at 8 PM is more than 48 hours off"
    assert (LATER, _utc(7, 1), "ahead") in _listed(NOON + timedelta(hours=16))


def test_a_game_without_a_time_is_taken_for_noon(slate):
    """The league leaves a playoff game's time open, and its file then says midnight."""
    Game.update(start_time_et=None).where(Game.game_id == EARLY).execute()
    Game.update(start_time_et=time(0, 0)).where(Game.game_id == LATE).execute()

    assert [at for game_id, at, _ in _listed(NOON) if game_id in (EARLY, LATE)] == [_utc(4, 17), _utc(4, 17)]


def test_a_clock_that_starts_during_the_games_hears_how_each_one_stands(slate):
    _snapshot(EARLY, 3)
    _snapshot(LATE, 2)

    found = live_games.coming(_utc(5, 4))

    assert {game.game_id: game.stands for game in found.games} == {
        EARLY: "final", LATE: "on", TOMORROW: "ahead", LATER: "ahead"}
    assert found.night.night == NIGHT and found.night.final is False


def test_before_the_first_tip_there_is_no_state_of_the_night(slate):
    _snapshot(EARLY, 1)
    assert live_games.coming(NOON).night is None


def test_a_day_without_games_is_looked_up_in_the_schedule_file(slate, monkeypatch):
    """The preseason is never in nba.games, and its games are on the screens live all the same."""
    Game.delete().where(Game.game_date == NIGHT).execute()
    asked = _file(
        monkeypatch,
        (PRESEASON, "2026-03-04T20:00:00Z", "SAS"),
        ("0012500032", "2026-03-05T20:00:00Z", "POR"),      # nba.games has that day's games: it is the one that counts
        ("0012500033", "2026-03-04T21:00:00Z", None),       # a place in a bracket, not a game yet
        ("0012500034", "2026-02-20T20:00:00Z", "SAS"),
    )

    found = live_games.coming(NOON)

    assert [(game.game_id, game.starts_at) for game in found.games] == [
        (PRESEASON, _utc(5, 1)), (TOMORROW, _utc(6, 0, 30))]
    assert asked == [settings.nba_season], "one file, however many days it is asked about"


@pytest.mark.parametrize("copy", [True, False], ids=["the copy we ship", "no copy either"])
def test_a_schedule_file_that_cannot_be_read_costs_no_list(slate, monkeypatch, copy):
    Game.delete().where(Game.game_date == NIGHT).execute()

    def refused(season):
        raise RuntimeError("403 Client Error")

    def shipped(season):
        if not copy:
            raise FileNotFoundError(season)
        return {"leagueSchedule": {"gameDates": [{"games": [
            {"gameId": PRESEASON, "gameDateTimeEst": "2026-03-04T20:00:00Z",
             "homeTeam": {"teamTricode": "SAS"}, "awayTeam": {"teamTricode": "DAL"}}]}]}}

    monkeypatch.setattr(nba_cdn, "fetch_league_schedule", refused)
    monkeypatch.setattr(nba_cdn, "load_static_schedule", shipped)

    assert [game_id for game_id, *_ in _listed(NOON)] == ([PRESEASON] if copy else []) + [TOMORROW]


# ---- which of the games asked for are read ----------------------------------------------------


def test_only_tonights_games_are_read(slate):
    """One moved to another day is waited for there, one of a night gone by is let go of."""
    _game("0022500891", date(2026, 3, 3), time(19, 0))
    asked = live_games.held_to_tonight(_utc(5, 1), [EARLY, TOMORROW, "0022500891"])

    assert (asked.night, asked.read, asked.tonight, asked.scheduled) == (NIGHT, [EARLY], {EARLY, LATE}, True)
    assert asked.starts == {EARLY: _utc(5, 0), LATE: _utc(5, 3), TOMORROW: _utc(6, 0, 30)}


def test_a_preseason_game_is_read_on_its_own_night_and_not_the_next(integration_db):
    asked = live_games.held_to_tonight(_utc(5, 1), [PRESEASON])
    assert (asked.read, asked.starts, asked.scheduled) == ([PRESEASON], {PRESEASON: None}, False)

    _snapshot(PRESEASON, 1)     # read tonight, and never played
    asked = live_games.held_to_tonight(_utc(5, 12), [PRESEASON])
    assert (asked.night, asked.read, asked.starts) == (date(2026, 3, 5), [], {})


def test_by_hand_the_games_are_those_on_or_about_to_be(slate):
    assert live_games.due(NOON) == []
    assert live_games.due(_utc(4, 23, 29)) == []
    assert live_games.due(_utc(4, 23, 30)) == [EARLY]
    assert sorted(live_games.due(_utc(5, 2, 45))) == [EARLY, LATE]


def test_by_hand_a_preseason_game_is_found_in_the_schedule_file(integration_db, monkeypatch):
    _file(monkeypatch, (PRESEASON, "2026-03-04T19:00:00Z", "SAS"))
    assert live_games.due(NOON) == [] and live_games.due(_utc(5, 1)) == [PRESEASON]


def test_the_stored_finals_are_read_only_once_a_game_is_final_and_failing_that_no_game_is_stored(slate, monkeypatch):
    calls = []

    def broken(night):
        calls.append(night)
        raise RuntimeError("canceling statement due to statement timeout")

    monkeypatch.setattr(live_games, "stored_final_games", broken)
    _snapshot(EARLY, 2)
    assert live_games.stand(NIGHT, [EARLY, LATE]).games == {EARLY: "on", LATE: "ahead"} and calls == []

    LiveGameScoreSnapshot.update(game_status=3).execute()
    standing = live_games.stand(NIGHT, [EARLY, LATE])
    assert standing.games == {EARLY: "final", LATE: "ahead"} and not standing.over and calls == [NIGHT]


# ---- a night, as gofer's clock has it read -----------------------------------------------------


class Nba:
    """The NBA's box score files over one night, by the time of day. A game's file is up 25 minutes before it
    tips; `plays` says when each one tipped and ended."""

    def __init__(self, monkeypatch, plays: dict[str, tuple[datetime, datetime]]):
        self.plays, self.read = plays, []
        monkeypatch.setattr(NBAApiExtractor, "get_live_box_score", self._box)
        monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", self._never)

    def _never(self, *_args):
        raise AssertionError("the scoreboard was read")

    def _box(self, game_id: str) -> dict | None:
        now = datetime.now(timezone.utc)
        self.read.append((game_id, now))
        tip, end = self.plays.get(game_id, (None, None))
        if tip is None or now < tip - timedelta(minutes=25):
            return None
        status = 1 if now < tip else 2 if now < end else 3
        players = [] if status == 1 else [{
            "status": "ACTIVE", "personId": WEMBY + int(game_id), "firstName": "Player", "familyName": game_id,
            "statistics": {"minutes": "PT20M00.00S", "minutesCalculated": "PT20M", "points": 20}}]
        return {"gameStatus": status, "period": 0 if status == 1 else 4, "gameClock": "",
                "homeTeam": {"teamTricode": "SAS", "score": 0 if status == 1 else 100, "players": players},
                "awayTeam": {"teamTricode": "DAL", "score": 0 if status == 1 else 90, "players": []}}


def _ask(at: datetime, *games: str):
    from schemas.live_stats import LiveGamesAsk

    with freeze_time(at):
        return asyncio.run(routes.read_nba_games(LiveGamesAsk(games=list(games)), "token")).data


def test_a_night_is_read_game_by_game_until_each_is_stored(slate, monkeypatch):
    nba = Nba(monkeypatch, {EARLY: (_utc(5, 0, 10), _utc(5, 2, 30)), LATE: (_utc(5, 3, 10), _utc(5, 5, 40))})

    def stands(answer) -> dict:
        return {game.game_id: game.stands for game in answer.games}

    # Half an hour before the first tip its file isn't up: nothing is stored but that there is a night.
    said = _ask(_utc(4, 23, 30), EARLY)
    assert stands(said) == {EARLY: "ahead", LATE: "ahead"} and said.status == "success"
    assert [(game.game_id, game.home_team, game.game_status) for game in said.sheet.games] == [
        (EARLY, "SAS", 1), (LATE, "POR", 1)], "the whole night is on the sheet from its first read"
    assert said.night.final is False and said.plays_due is None

    said = _ask(_utc(5, 0, 12), EARLY)
    assert stands(said) == {EARLY: "on", LATE: "ahead"}
    assert [line.game_id for line in said.sheet.lines] == [EARLY] and said.plays_due == [EARLY]

    # Over at 9:30 PM: read a quarter of an hour more, then stored, with the late game still to come.
    assert stands(_ask(_utc(5, 2, 31), EARLY)) == {EARLY: "final", LATE: "ahead"}
    assert stands(_ask(_utc(5, 2, 40), EARLY)) == {EARLY: "final", LATE: "ahead"}
    said = _ask(_utc(5, 2, 47), EARLY, LATE)
    assert stands(said) == {EARLY: "stored", LATE: "ahead"}
    assert (said.all_games_complete, said.night.final) == (False, False)

    # A clock whose answer was lost asks for the stored one again: it isn't read, and hears so.
    nba.read.clear()
    said = _ask(_utc(5, 3, 15), EARLY, LATE)
    assert stands(said) == {EARLY: "stored", LATE: "on"} and [game_id for game_id, _ in nba.read] == [LATE]

    assert _ask(_utc(5, 5, 41), LATE).night.final is False
    said = _ask(_utc(5, 5, 57), LATE)
    assert stands(said) == {EARLY: "stored", LATE: "stored"}
    assert (said.all_games_complete, said.night.final) == (True, True)

    # Nothing is left to read, and a clock that starts now still hears that the night is over.
    nba.read.clear()
    said = _ask(_utc(5, 6), EARLY, LATE)
    assert (said.status, said.sheet, said.night.final, nba.read) == ("skipped", None, True, [])
    found = live_games.coming(_utc(5, 6))
    assert found.night.final is True and {game.stands for game in found.games if game.game_id in (EARLY, LATE)} == {"stored"}


def test_a_postponed_game_keeps_the_night_open_and_is_waited_for_at_its_new_time(slate, monkeypatch):
    nba = Nba(monkeypatch, {EARLY: (_utc(5, 0, 10), _utc(5, 2, 30))})       # LATE never tips
    _ask(_utc(5, 2, 31), EARLY)
    said = _ask(_utc(5, 3, 30), EARLY, LATE)
    assert {game.game_id: game.stands for game in said.games} == {EARLY: "stored", LATE: "ahead"}
    assert said.night.final is False

    # The schedule's daily read has it in two days.
    Game.update(game_date=date(2026, 3, 6), start_time_et=time(21, 0)).where(Game.game_id == LATE).execute()
    nba.read.clear()
    said = _ask(_utc(5, 4), LATE)
    assert nba.read == [] and said.night.final is True
    assert [(game.game_id, game.starts_at, game.stands) for game in said.games] == [
        (EARLY, _utc(5, 0), "stored"), (LATE, _utc(7, 2), "ahead")]


def test_a_game_moved_halfway_holds_no_night_open_for_good(slate, monkeypatch):
    """Its lines are still live, and only a read closes them, half an hour on: so the clock keeps a game to read until then."""
    nba = Nba(monkeypatch, {EARLY: (_utc(5, 0, 10), _utc(5, 2, 30)), LATE: (_utc(5, 3, 10), _utc(5, 5, 40))})
    _ask(_utc(5, 2, 31), EARLY)
    assert {game.stands for game in _ask(_utc(5, 2, 47), EARLY, LATE).games} == {"stored", "ahead"}
    _ask(_utc(5, 3, 15), LATE)
    Game.update(game_date=date(2026, 3, 5)).where(Game.game_id == LATE).execute()

    said = _ask(_utc(5, 3, 16), LATE)
    assert {game.game_id: game.stands for game in said.games} == {EARLY: "final", LATE: "ahead"}
    assert said.night.final is False

    nba.read.clear()
    assert _ask(_utc(5, 3, 30), EARLY).games[0].stands == "final" and [game_id for game_id, _ in nba.read] == [EARLY]
    said = _ask(_utc(5, 3, 46), EARLY)
    assert said.games[0].stands == "stored" and said.night.final is True


def test_a_preseason_night_is_read_live_and_no_flow_hears_of_it(integration_db, monkeypatch):
    Nba(monkeypatch, {PRESEASON: (_utc(5, 0, 10), _utc(5, 2, 30))})

    said = _ask(_utc(5, 0, 12), PRESEASON)
    assert [(game.game_id, game.starts_at, game.stands) for game in said.games] == [(PRESEASON, None, "on")]
    assert [line.game_id for line in said.sheet.lines] == [PRESEASON] and said.night is None

    _ask(_utc(5, 2, 31), PRESEASON)
    said = _ask(_utc(5, 2, 47), PRESEASON)
    assert said.games[0].stands == "stored" and said.night is None
