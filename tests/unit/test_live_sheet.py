"""The live sheet's shape (services/live_sheet.py): what the live wire streams.

A line must read like the backend's GET /v1/live/players/today line, so a
screen can lay a pushed line over the answer it holds; a game like a score
snapshot. The queries themselves run against Postgres in
tests/integration/test_live_sheet_queries.py.
"""

from __future__ import annotations

from datetime import date, datetime

from schemas.pipeline import LiveSheet
from services.live_sheet import GAME_FIELDS, LINE_FIELDS, sheet_from_rows

GAME_DATE = date(2026, 3, 4)


def _line(player_id, name, fpts, at):
    values = {
        "player_id": player_id, "espn_id": player_id + 1, "player_name": name, "game_id": "0022500901",
        "game_status": 2, "period": 3, "game_clock": "PT04M10.00S", "fpts": fpts, "pts": 20, "reb": 9,
        "ast": 3, "stl": 1, "blk": 4, "tov": 2, "min": 27, "fgm": 8, "fga": 15, "fg3m": 1, "fg3a": 4,
        "ftm": 3, "fta": 4, "last_updated": at,
    }
    return tuple(values[f] for f in LINE_FIELDS)


def _game(at):
    values = {
        "game_id": "0022500901", "home_team": "SAS", "away_team": "DAL", "home_score": 81,
        "away_score": 77, "period": 3, "game_clock": "PT04M10.00S", "game_status": 2, "captured_at": at,
    }
    return tuple(values[f] for f in GAME_FIELDS)


def test_lines_read_like_the_backends_live_lines():
    sheet = sheet_from_rows(
        GAME_DATE,
        [_line(1641705, "Victor Wembanyama", 48, datetime(2026, 3, 5, 1, 30, 2, 500000))],
        [_game(datetime(2026, 3, 5, 1, 30, 2, 900000))],
    )

    line = sheet["lines"][0]
    assert line["player_name"] == "Victor Wembanyama"
    assert line["player_id"] == 1641705 and line["espn_id"] == 1641706
    assert line["game_date"] == "2026-03-04"
    assert line["last_updated"] == "2026-03-05T01:30:02.500000"
    # Every field of the backend's LivePlayerItem, and nothing else.
    assert set(line) == {
        "espn_id", "player_id", "player_name", "game_id", "game_date", "game_status", "period",
        "game_clock", "fpts", "pts", "reb", "ast", "stl", "blk", "tov", "min", "fgm", "fga",
        "fg3m", "fg3a", "ftm", "fta", "last_updated",
    }
    assert sheet["games"][0]["captured_at"] == "2026-03-05T01:30:02.900000"
    LiveSheet.model_validate(sheet)


def test_written_at_is_the_newest_stamp_on_the_sheet():
    sheet = sheet_from_rows(
        GAME_DATE,
        [
            _line(1, "A", 30, datetime(2026, 3, 5, 1, 30, 2)),
            _line(2, "B", 20, datetime(2026, 3, 5, 1, 30, 3, 250000)),
        ],
        [_game(datetime(2026, 3, 5, 1, 30, 1))],
    )

    assert sheet["written_at"] == "2026-03-05T01:30:03.250000"
    assert [line["player_id"] for line in sheet["lines"]] == [1, 2]  # the query's order is kept


def test_a_night_before_its_first_line_has_its_games_and_no_lines():
    sheet = sheet_from_rows(GAME_DATE, [], [_game(None)])

    assert sheet["lines"] == []
    assert sheet["games"][0]["captured_at"] is None
    assert sheet["written_at"] is None
    LiveSheet.model_validate(sheet)
