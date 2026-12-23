"""
The pure helpers of the projection's loader (services/live_projection_inputs.py):
which game each verdict of the availability feed is read for, and how far back the
live-written games are looked for.
"""

from __future__ import annotations

from datetime import date

import pytest

import pipelines.daily_rankings as daily_rankings
from services.live_projection_inputs import (
    COACH,
    EARLY_DAYS,
    FLOOR,
    Feed,
    FeedVerdict,
    early_since,
    read_feed,
    teams_now,
)
from services.live_projection_shapes import BoxLine, Word
from services.status_table import StatusTable

pytestmark = pytest.mark.unit


def line(pid: int, team: str, day: str, game_id: str = "") -> BoxLine:
    return BoxLine(player_id=pid, team=team, game_id=game_id or f"{team}{day}", game_date=date.fromisoformat(day),
                   minutes=30.0, stats={})


def test_a_player_is_on_his_profiles_team_else_his_latest_lines():
    # 1 has a profile on SAS; 2 has none and last played for DAL (traded from SAS);
    # 3 has a profile on OKC though his lines are SAS's; 4 has none and played for OKC.
    lines = [
        line(2, "SAS", "2026-12-01"),
        line(2, "DAL", "2026-12-05"),
        line(1, "SAS", "2026-12-11"),
        line(3, "SAS", "2026-12-04"),
        line(4, "OKC", "2026-12-04"),
    ]

    assert teams_now(lines, {1: "SAS", 3: "OKC"}) == {1: "SAS", 2: "DAL", 3: "OKC", 4: "OKC"}


def test_two_lines_on_one_date_give_the_later_games_team_whatever_the_row_order():
    # No profile; two lines dated the same day (a suspended game's line, say): the later game's team counts.
    lines = [line(5, "DAL", "2026-12-11", "0022600300"), line(5, "SAS", "2026-12-11", "0022600299")]

    assert teams_now(lines, {}) == teams_now(list(reversed(lines)), {}) == {5: "DAL"}


# ---- what the availability feed says of a game ahead ------------------------------------------
#
# SAS last played on Dec 10 and plays on the 12th, the 13th and the 16th. Player 1 played its last game,
# the others are on it by profile alone. The engine's tests hold its own reading to the same rows
# (features, engine/src/load.rs).

LAST, TODAY, TOMORROW, LATER = (date(2026, 12, d) for d in (10, 12, 13, 16))
SPURS = [line(1, "SAS", "2026-12-08"), line(1, "SAS", "2026-12-10")]


def said(pid: int, day: date, verdict: str, by: str = "nba_report", **more) -> FeedVerdict:
    return FeedVerdict(player_id=pid, day=day, verdict=verdict, decided_by=by, **more)


def settled(pid: int, day: date, verdict: str, reason: str = "") -> FeedVerdict:
    return said(pid, day, verdict, "nba_boxscore", final=True, reason=reason)


def feed(*verdicts: FeedVerdict, filed=(), lines=SPURS) -> Feed:
    teams = {pid: "SAS" for pid in range(2, 9)}
    return read_feed(TODAY, verdicts, filed, lines, teams, {"SAS": [TODAY, TOMORROW, LATER]}, StatusTable())


def test_an_out_counts_for_the_game_it_is_about_alone():
    read = feed(
        # out of the last game, by the box score or still by the report: nothing of the next
        settled(3, LAST, "out", "INACTIVE_INJURY"),
        said(4, LAST, "out", expected_return=LATER),
        # out of tonight's, with a return still to come and with one that has passed
        said(5, TODAY, "out", expected_return=LATER),
        said(6, TODAY, "out", expected_return=date(2026, 12, 11)),
        # out of tomorrow's: that game's chance and no other's
        said(7, TOMORROW, "out"),
    )
    assert read.out == {5: LATER, 6: None}
    assert read.statuses == {7: ((TOMORROW, 0.0),)}
    assert (read.words[3].was_out, read.words[4].was_out, read.words[5].was_out) == (True, True, False)


def test_a_verdict_between_games_is_the_next_games_and_an_old_one_is_no_ones():
    assert feed(said(3, date(2026, 12, 11), "out")).out == {3: None}
    waiting = [FeedVerdict(3, date(2026, 12, 9), "out")]
    # a team that has not played yet this season
    assert read_feed(TODAY, waiting, (), (), {3: "SAS"}, {"SAS": [TODAY]}, StatusTable()).out == {}


def test_espn_fantasys_out_is_not_heard_from_a_player_already_out_of_the_last_game():
    read = feed(
        settled(3, LAST, "out", "INACTIVE_INJURY"), said(3, TODAY, "out", FLOOR),
        # he played the last game, so ESPN has news of him
        settled(1, LAST, "available"), said(1, TODAY, "out", FLOOR),
        # his coach left him out of it, and no report
        settled(4, LAST, "out", COACH), said(4, TODAY, "out", FLOOR),
    )
    assert read.out == {1: None, 4: None}
    assert read.words[3] == Word(was_out=True) and not read.words[4].was_out


def test_a_team_the_feed_followed_or_that_has_filed_has_a_word_for_everyone():
    assert feed().words == {}
    rows = (
        settled(3, LAST, "questionable"),
        settled(3, date(2026, 12, 11), "available"),        # a game the season does not count, settled since
        said(4, TODAY, "available"),
        settled(5, LAST, "out", "INACTIVE_GLEAGUE_TWOWAY"),
    )
    words = feed(*rows).words
    assert set(words) == set(range(1, 9)) and words[1] == Word()
    assert (words[3].was_out, words[4].available, words[5].was_out) == (False, True, True)
    # a report that names one of its players for tonight is its report; one for tomorrow is not
    assert feed(*rows, filed=[(TODAY, 4)]).words[1].filed and not feed(*rows, filed=[(TOMORROW, 4)]).words[1].filed
    assert set(feed(filed=[(TODAY, 4)]).words) == set(range(1, 9))


def test_once_the_game_of_the_day_is_over_its_verdicts_are_spent():
    rows = (said(3, TODAY, "out"), said(4, TODAY, "out"), said(4, TOMORROW, "out"))
    before = feed(*rows)
    assert before.out == {3: None, 4: None} and before.statuses == {4: ((TOMORROW, 0.0),)}
    after = feed(*rows, lines=[*SPURS, line(1, "SAS", "2026-12-12")])
    assert after.out == {4: None} and after.statuses == {}
    assert after.words[3].was_out and after.words[4].was_out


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
