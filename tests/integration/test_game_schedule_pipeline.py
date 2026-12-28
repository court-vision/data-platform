"""A game is stored as final only once the league game log has finished with it.

The log lists a game while it is played and can answer with a moment from the
fourth quarter after the buzzer. The post-game batch runs game_schedule as soon
as the scoreboard calls the night final, so the last game of 2026-12-02 was
stored as a 104-107 final (it ended 122-124) and stayed that way for a day:
the run had succeeded, and a success is not repeated that night.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

import pytest
from freezegun import freeze_time

from cv_core.db.models.nba.games import Game
from cv_core.db.models.nba.live_game_score_snapshots import LiveGameScoreSnapshot
from pipelines.game_schedule import GameSchedulePipeline, final_scores
from schemas.common import ApiStatus

NIGHT = date(2026, 12, 2)
EARLY = "0022600327"   # MEM @ DET, long over
LATE = "0022600335"    # MIN @ LAC, the 10:30 PM tip


def _rows(game_id: str, game_date: date, home: tuple, away: tuple) -> list[dict]:
    """A game's two LeagueGameLog rows: (team, points, W/L) for each side."""
    day = game_date.isoformat()
    return [
        {"GAME_ID": game_id, "GAME_DATE": day, "TEAM_ABBREVIATION": home[0],
         "MATCHUP": f"{home[0]} vs. {away[0]}", "PTS": home[1], "WL": home[2]},
        {"GAME_ID": game_id, "GAME_DATE": day, "TEAM_ABBREVIATION": away[0],
         "MATCHUP": f"{away[0]} @ {home[0]}", "PTS": away[1], "WL": away[2]},
    ]


def _scheduled(game_id: str, game_date: date, home: str, away: str) -> None:
    Game.create(
        game_id=game_id, game_date=game_date, season="2026-27",
        home_team=home, away_team=away, status="scheduled", start_time_et=time(22, 30),
    )


def _snapshot(game_id: str, status: int, minute: int, home: int, away: int) -> None:
    LiveGameScoreSnapshot.create(
        game_id=game_id, game_date=NIGHT, home_team="LAC", away_team="MIN",
        home_score=home, away_score=away, period=4, game_clock=None, game_status=status,
        captured_at=datetime(2026, 12, 3, 5, 0) + timedelta(minutes=minute),
    )


# The first post-game poll of the night, five minutes after the late game's final box score.
FIRST_POLL = "2026-12-03T06:15:00Z"


def _run(log: list[dict], night: date = NIGHT, at: str = FIRST_POLL):
    pipeline = GameSchedulePipeline()
    pipeline.nba_extractor.get_league_game_log = lambda _season: log
    with freeze_time(at):
        return pipeline._run_sync(nba_date=night)


@pytest.fixture
def slate(integration_db):
    _scheduled(EARLY, NIGHT, "DET", "MEM")
    _scheduled(LATE, NIGHT, "LAC", "MIN")


EARLY_FINAL = _rows(EARLY, NIGHT, ("DET", 97, "W"), ("MEM", 89, "L"))


@pytest.mark.integration
def test_a_score_behind_the_final_box_score_is_held_back_and_the_run_retried(slate, measured):
    """2026-12-03 06:15 UTC, as it happened: the log had the late game at 104-107."""
    _snapshot(LATE, 2, 55, home=104, away=107)
    _snapshot(LATE, 3, 70, home=122, away=124)

    result = _run(EARLY_FINAL + _rows(LATE, NIGHT, ("LAC", 104, "L"), ("MIN", 107, "W")))

    # Not a success, so the next post-game poll runs it again.
    assert result.status == ApiStatus.ERROR
    assert LATE in result.error
    assert [(point["subject"], point["outcome"]) for point in measured("pipeline.run")] == [("game_schedule", "refused")]

    late = Game.get_by_id(LATE)
    assert (late.status, late.home_score, late.away_score) == ("scheduled", None, None)
    # The rest of the night is not held up with it.
    early = Game.get_by_id(EARLY)
    assert (early.status, early.home_score, early.away_score) == ("final", 97, 89)


@pytest.mark.integration
def test_the_next_poll_stores_the_game_once_the_log_has_caught_up(slate):
    _snapshot(LATE, 3, 70, home=122, away=124)
    assert _run(EARLY_FINAL + _rows(LATE, NIGHT, ("LAC", 104, "L"), ("MIN", 107, "W"))).status == ApiStatus.ERROR

    result = _run(EARLY_FINAL + _rows(LATE, NIGHT, ("LAC", 122, "L"), ("MIN", 124, "W")))

    assert result.status == ApiStatus.SUCCESS
    late = Game.get_by_id(LATE)
    assert (late.status, late.home_score, late.away_score) == ("final", 122, 124)


@pytest.mark.integration
def test_a_game_the_log_has_no_winner_for_is_still_in_play(slate):
    """No box score to compare with (the live pipeline never saw it end): the log's own word decides."""
    result = _run(EARLY_FINAL + _rows(LATE, NIGHT, ("LAC", 104, None), ("MIN", 107, None)))

    assert result.status == ApiStatus.ERROR
    assert Game.get_by_id(LATE).status == "scheduled"
    assert Game.get_by_id(EARLY).status == "final"


@pytest.mark.integration
def test_a_game_listed_with_empty_results_is_still_in_play(slate):
    """The column is there and says nothing: that is a game in play, not a payload without results."""
    result = _run(EARLY_FINAL + _rows(LATE, NIGHT, ("LAC", 104, ""), ("MIN", 107, "")))

    assert result.status == ApiStatus.ERROR
    assert Game.get_by_id(LATE).status == "scheduled"
    assert Game.get_by_id(EARLY).status == "final"


@pytest.mark.integration
def test_a_game_in_play_on_a_later_date_is_skipped_without_failing_the_run(slate):
    """A run for last night made while tonight's early game is on: nothing of last night's is waiting."""
    tonight = NIGHT + timedelta(days=1)
    tip = "0022600340"
    _scheduled(tip, tonight, "MIA", "WAS")
    log = (
        EARLY_FINAL
        + _rows(LATE, NIGHT, ("LAC", 122, "L"), ("MIN", 124, "W"))
        + _rows(tip, tonight, ("MIA", 31, None), ("WAS", 28, None))
    )

    result = _run(log)

    assert result.status == ApiStatus.SUCCESS
    assert result.records_processed == 2
    in_play = Game.get_by_id(tip)
    assert (in_play.status, in_play.home_score) == ("scheduled", None)


@pytest.mark.integration
def test_a_score_ahead_of_the_box_score_is_the_logs_to_give(slate):
    """A basket added after the live file stopped moving: the log is the later word."""
    _snapshot(LATE, 3, 70, home=122, away=124)

    result = _run(EARLY_FINAL + _rows(LATE, NIGHT, ("LAC", 122, "L"), ("MIN", 126, "W")))

    assert result.status == ApiStatus.SUCCESS
    assert Game.get_by_id(LATE).away_score == 126


@pytest.mark.integration
def test_a_score_still_behind_two_hours_after_the_final_is_the_logs_to_give(slate):
    """Points taken off after the live file stopped moving: the log is not late, it is right.

    Held against the box score all night, the run would fail every poll until
    the window closed, and the standings with it.
    """
    _snapshot(LATE, 3, 70, home=122, away=124)
    # The live file is read again while the game settles: the two hours run from the final, not from this.
    _snapshot(LATE, 3, 85, home=122, away=124)
    log = EARLY_FINAL + _rows(LATE, NIGHT, ("LAC", 122, "L"), ("MIN", 123, "W"))

    assert _run(log, at="2026-12-03T08:00:00Z").status == ApiStatus.ERROR
    assert Game.get_by_id(LATE).status == "scheduled"

    result = _run(log, at="2026-12-03T08:15:00Z")

    assert result.status == ApiStatus.SUCCESS
    late = Game.get_by_id(LATE)
    assert (late.status, late.home_score, late.away_score) == ("final", 122, 123)


@pytest.mark.integration
def test_an_older_nights_game_is_never_held_against_its_box_score(slate):
    """Only the night the run is for can still be behind; yesterday's score is the log's."""
    _snapshot(LATE, 3, 70, home=122, away=124)

    result = _run(
        EARLY_FINAL + _rows(LATE, NIGHT, ("LAC", 122, "L"), ("MIN", 123, "W")),
        night=NIGHT + timedelta(days=1),
    )

    assert result.status == ApiStatus.SUCCESS
    assert Game.get_by_id(LATE).away_score == 123


@pytest.mark.integration
def test_a_night_whose_box_scores_cannot_be_read_waits_for_a_poll_that_can(slate, monkeypatch):
    """Without the comparison a poll cannot tell a finished log from a late one: the night is held, not guessed."""
    yesterday = "0022600320"
    _scheduled(yesterday, NIGHT - timedelta(days=1), "BOS", "NYK")
    _snapshot(LATE, 3, 70, home=122, away=124)
    log = (
        EARLY_FINAL
        + _rows(LATE, NIGHT, ("LAC", 104, "L"), ("MIN", 107, "W"))
        + _rows(yesterday, NIGHT - timedelta(days=1), ("BOS", 110, "W"), ("NYK", 101, "L"))
    )

    def unreadable(*_args, **_kwargs):
        raise RuntimeError("canceling statement due to statement timeout")

    with monkeypatch.context() as patch:
        patch.setattr("pipelines.game_schedule.final_scores", unreadable)
        result = _run(log)

    assert result.status == ApiStatus.ERROR
    assert (Game.get_by_id(EARLY).status, Game.get_by_id(LATE).status) == ("scheduled", "scheduled")
    # Another night's game was never the comparison's to hold.
    assert Game.get_by_id(yesterday).status == "final"

    # The next poll reads them, and holds only the game that is behind.
    assert _run(log).status == ApiStatus.ERROR
    assert (Game.get_by_id(EARLY).status, Game.get_by_id(LATE).status) == ("final", "scheduled")


@pytest.mark.integration
def test_a_log_without_the_result_column_is_read_as_before(slate):
    log = [{k: v for k, v in row.items() if k != "WL"} for row in EARLY_FINAL]

    assert _run(log).status == ApiStatus.SUCCESS
    assert Game.get_by_id(EARLY).status == "final"


@pytest.mark.integration
def test_final_scores_are_the_newest_final_snapshot_of_each_game(integration_db):
    _snapshot(LATE, 2, 55, home=104, away=107)
    _snapshot(LATE, 3, 70, home=122, away=123)
    _snapshot(LATE, 3, 72, home=122, away=124)   # a buzzer review settled a minute later
    LiveGameScoreSnapshot.create(                # another night's game
        game_id=EARLY, game_date=NIGHT - timedelta(days=1), home_team="DET", away_team="MEM",
        home_score=97, away_score=89, game_status=3,
    )

    assert final_scores(NIGHT) == {LATE: {"LAC": 122, "MIN": 124}}
    # Only the box scores that went final since a given moment: the first final snapshot, not the newest.
    assert final_scores(NIGHT, since=datetime(2026, 12, 3, 6, 10)) == {LATE: {"LAC": 122, "MIN": 124}}
    assert final_scores(NIGHT, since=datetime(2026, 12, 3, 6, 11)) == {}


@pytest.mark.integration
def test_a_game_went_final_when_it_last_left_play(integration_db):
    """A final the live file took back (time put on the clock) is not when the game ended."""
    _snapshot(LATE, 3, 60, home=120, away=124)
    _snapshot(LATE, 2, 62, home=120, away=124)
    _snapshot(LATE, 3, 70, home=122, away=124)

    assert final_scores(NIGHT, since=datetime(2026, 12, 3, 6, 10)) == {LATE: {"LAC": 122, "MIN": 124}}
    assert final_scores(NIGHT, since=datetime(2026, 12, 3, 6, 11)) == {}

    # Back in play as the newest snapshot has it: not final at all.
    _snapshot(LATE, 2, 75, home=122, away=124)
    assert final_scores(NIGHT) == {}
