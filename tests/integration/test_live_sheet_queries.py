"""The live sheet's two queries against Postgres (services/facts/live_sheet.py).

The sheet is the night as a live run left it, for the live wire: every line of
the date with its player's name and ESPN id, and each game's newest snapshot.
"""

from __future__ import annotations

from datetime import date, datetime

import pytest

from cv_core.db.models.nba.live_game_score_snapshots import LiveGameScoreSnapshot
from cv_core.db.models.nba.live_player_stats import LivePlayerStats
from cv_core.db.models.nba.players import Player
from schemas.live_stats import LiveSheet
from services.facts.live_sheet import live_sheet

pytestmark = pytest.mark.integration

GAME_DATE = date(2026, 3, 4)
SPURS = "0022500901"
LATE = "0022500902"  # on the slate, not tipped: snapshots, no lines
WEMBY = 1641705
FOX = 1628368


def _player(player_id: int, name: str, espn_id: int | None) -> None:
    Player.create(id=player_id, name=name, name_normalized=name.lower(), espn_id=espn_id)


def _line(player_id: int, game_id: str, game_date: date, fpts: int, at: datetime, on_court: bool = False) -> None:
    LivePlayerStats.create(
        player=player_id, game_id=game_id, game_date=game_date, period=3, game_clock="PT04M10.00S",
        game_status=2, fpts=fpts, pts=fpts // 2, reb=8, ast=3, stl=1, blk=4, tov=2, min=27,
        fgm=8, fga=15, fg3m=1, fg3a=4, ftm=3, fta=4, on_court=on_court, last_updated=at,
    )


def _snapshot(game_id: str, game_date: date, status: int, home: int, away: int, at: datetime) -> None:
    LiveGameScoreSnapshot.create(
        game_id=game_id, game_date=game_date, home_team="SAS", away_team="SAC", home_score=home,
        away_score=away, period=3 if status == 2 else None, game_clock="PT04M10.00S" if status == 2 else None,
        game_status=status, captured_at=at,
    )


def test_the_sheet_holds_every_line_and_each_games_newest_snapshot():
    _player(WEMBY, "Victor Wembanyama", 5104157)
    _player(FOX, "De'Aaron Fox", None)
    _line(WEMBY, SPURS, GAME_DATE, 52, datetime(2026, 3, 5, 1, 30, 2), on_court=True)
    _line(FOX, SPURS, GAME_DATE, 31, datetime(2026, 3, 5, 1, 30, 2, 400000))
    _line(FOX, "0022500801", date(2026, 3, 3), 40, datetime(2026, 3, 4, 3, 0))  # last night: not on it
    _snapshot(SPURS, GAME_DATE, 2, 70, 66, datetime(2026, 3, 5, 1, 29, 47))
    _snapshot(SPURS, GAME_DATE, 2, 81, 77, datetime(2026, 3, 5, 1, 30, 2, 600000))
    _snapshot(LATE, GAME_DATE, 1, 0, 0, datetime(2026, 3, 5, 1, 30, 2, 700000))

    sheet = live_sheet(GAME_DATE, [SPURS, LATE])

    assert [(line["player_name"], line["fpts"], line["espn_id"], line["on_court"]) for line in sheet["lines"]] == [
        ("Victor Wembanyama", 52, 5104157, True),
        ("De'Aaron Fox", 31, None, False),
    ]
    assert sheet["lines"][0]["game_date"] == "2026-03-04"
    games = {game["game_id"]: game for game in sheet["games"]}
    assert set(games) == {SPURS, LATE}
    assert (games[SPURS]["home_score"], games[SPURS]["away_score"]) == (81, 77)
    assert games[LATE]["game_status"] == 1
    assert sheet["written_at"] == "2026-03-05T01:30:02.700000"
    LiveSheet.model_validate(sheet)


def test_a_game_with_lines_is_on_the_sheet_though_the_slate_misses_it():
    _player(WEMBY, "Victor Wembanyama", 5104157)
    _line(WEMBY, SPURS, GAME_DATE, 52, datetime(2026, 3, 5, 1, 30, 2))
    _snapshot(SPURS, GAME_DATE, 2, 81, 77, datetime(2026, 3, 5, 1, 30, 2))

    sheet = live_sheet(GAME_DATE, [])

    assert [game["game_id"] for game in sheet["games"]] == [SPURS]


def test_a_night_with_nothing_written_is_an_empty_sheet():
    sheet = live_sheet(GAME_DATE, [SPURS])

    assert sheet == {"game_date": "2026-03-04", "written_at": None, "games": [], "lines": []}
