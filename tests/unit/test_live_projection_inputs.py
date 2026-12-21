"""
The pure helpers of the projection's loader (services/live_projection_inputs.py):
which players read tomorrow's verdicts once their team's game of the day is over,
and how far back the live-written games are looked for.
"""

from __future__ import annotations

from datetime import date

import pipelines.daily_rankings as daily_rankings
from services.live_projection_inputs import EARLY_DAYS, early_since, turned_players
from services.live_projection_shapes import BoxLine


def line(pid: int, team: str, day: str, game_id: str = "") -> BoxLine:
    return BoxLine(player_id=pid, team=team, game_id=game_id or f"{team}{day}", game_date=date.fromisoformat(day),
                   minutes=30.0, stats={})


def test_a_player_without_a_profile_turns_with_his_latest_lines_team():
    # 1 has a profile on SAS; 2 has none and last played for DAL (traded from SAS);
    # 3 has a profile on OKC though his lines are SAS's; 4 has none and played for OKC.
    lines = [
        line(2, "SAS", "2026-12-01"),
        line(2, "DAL", "2026-12-05"),
        line(1, "SAS", "2026-12-11"),
        line(3, "SAS", "2026-12-04"),
        line(4, "OKC", "2026-12-04"),
    ]

    assert turned_players(lines, {1: "SAS", 3: "OKC"}, {"SAS", "DAL"}) == {1, 2}


def test_two_lines_on_one_date_turn_with_the_later_game_whatever_the_row_order():
    # No profile; two lines dated the same day (a suspended game's line, say): the later game's team counts.
    lines = [line(5, "DAL", "2026-12-11", "0022600300"), line(5, "SAS", "2026-12-11", "0022600299")]

    assert turned_players(lines, {}, {"DAL"}) == {5}
    assert turned_players(list(reversed(lines)), {}, {"DAL"}) == {5}
    assert turned_players(lines, {}, {"SAS"}) == set()


def test_the_live_written_games_reach_back_to_the_last_game_day_after_a_break(monkeypatch):
    as_of = date(2027, 2, 22)
    monkeypatch.setattr(daily_rankings, "last_game_day", lambda before, season: date(2027, 2, 18))

    assert early_since("2026-27", as_of) == date(2027, 2, 18)


def test_on_a_normal_night_they_reach_back_the_usual_days(monkeypatch):
    as_of = date(2026, 12, 11)
    monkeypatch.setattr(daily_rankings, "last_game_day", lambda before, season: date(2026, 12, 10))

    assert early_since("2026-27", as_of) == date(2026, 12, 11 - EARLY_DAYS)
    monkeypatch.setattr(daily_rankings, "last_game_day", lambda before, season: None)
    assert early_since("2026-27", as_of) == date(2026, 12, 11 - EARLY_DAYS)
