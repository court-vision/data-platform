"""
A plan read from the database (services/steps/plans.py): when a night has one, and what a morning's is.
"""

import asyncio
from datetime import date, datetime, time, timedelta, timezone

import pytest
from freezegun import freeze_time

from cv_core.db.models.nba.games import Game
from sources.nba_api import NBAApiExtractor
from services.steps import plan_times, plans
from services.facts import nights, schedule_change

pytestmark = pytest.mark.integration

NIGHT = date(2026, 3, 4)            # its last tip is at 22:00 ET: the window is 00:30 to 04:30 ET on the 5th
MORNING = NIGHT + timedelta(days=1)


def et(hour: int, minute: int = 0, day: int = 5) -> datetime:
    """Eastern standard time on that day of March 2026, as UTC."""
    return datetime(2026, 3, day, hour, minute, tzinfo=timezone.utc) + timedelta(hours=5)


@pytest.fixture
def night(integration_db, monkeypatch):
    """Two games, which live stats says nothing of, and a scoreboard that is asked."""
    Game.delete().execute()
    for game_id, tip in (("0022500901", time(19, 0)), ("0022500902", time(22, 0))):
        Game.create(game_id=game_id, game_date=NIGHT, season="2025-26", home_team="BOS", away_team="NYK",
                    status="scheduled", start_time_et=tip)
    state = {"final": False, "stored": False, "asked": 0}

    def check_final(self, day):
        state["asked"] += 1
        if isinstance(state["final"], Exception):
            raise state["final"]
        return state["final"]

    monkeypatch.setattr(NBAApiExtractor, "check_all_games_final", check_final)
    monkeypatch.setattr(plans, "_stored_final", lambda night: state["stored"])
    yield state
    Game.delete().execute()


def read(at: datetime, plan="night", day=NIGHT):
    with freeze_time(at):
        return asyncio.run(plans.read(plan, day))


def test_a_night_has_none_while_its_games_cant_be_over(night):
    answer = read(et(21, day=4))
    assert answer.plan is None and answer.until == et(1, 30)    # an hour after the last should have ended
    assert night["asked"] == 0                                  # the scoreboard could still show the night before


def test_a_night_live_stats_calls_final_has_one_at_once(night):
    night["stored"] = True
    answer = read(et(0, 10))                                    # sooner than two hours and a half after the last tip
    assert [step.pipeline for step in answer.plan.steps] == [config.name for config in plans.pipelines_of("night")]
    assert answer.plan.closes_at == et(4, 30) and night["asked"] == 0


def test_a_night_it_never_calls_final_goes_by_the_scoreboard(night):
    assert read(et(1, 30)).plan is None and read(et(1, 30)).until is None    # when to ask again is the flow's to say
    night["final"] = RuntimeError("the scoreboard is down")
    assert "couldn't be read" in read(et(1, 45)).said
    night["final"] = True
    assert len(read(et(2)).plan.steps) == 11


def test_a_night_nobody_asked_about_in_time_still_has_one(night):
    late = read(et(9))
    assert len(late.plan.steps) == 11 and late.plan.closes_at == et(4, 30) and night["asked"] == 0


def test_a_day_with_no_games_has_nothing_to_run(night):
    answer = read(et(1), day=NIGHT - timedelta(days=1))
    assert answer.plan.steps == [] and answer.said == "no games that night"


def test_a_backfill_is_the_nights_list_for_as_long_as_what_stands_now_is_its_own(night):
    morning_after = read(et(9), "backfill").plan
    assert [step.pipeline for step in morning_after.steps] == [config.name for config in plans.pipelines_of("night")]
    later = read(et(9, day=7), "backfill").plan
    steps = {step.pipeline: step for step in later.steps}
    assert set(steps) == {"player_game_stats", "player_rolling_stats", "game_schedule", "game_plays", "lineup_snapshots", "move_ledger"}
    assert steps["lineup_snapshots"].after == []                # the scores it comes after are left out
    assert steps["move_ledger"].after == ["player_game_stats", "lineup_snapshots"]
    assert later.closes_at == et(11, day=7) and night["asked"] == 0
    assert all(step.not_before is None or step.not_before < et(9, day=7) for step in later.steps)


def test_a_night_that_cant_be_run_again_says_why(night):
    assert plans.no_backfill(NIGHT, et(4, 29)).startswith("The night of 2026-03-04 runs by itself until 3:30 AM CT on March 5.")
    assert read(et(2), "backfill").plan.steps == []             # and so does a plan that is started all the same
    assert plans.no_backfill(NIGHT, et(4, 31)) is None
    assert plans.no_backfill(NIGHT - timedelta(days=1), et(9)) == "There were no games on 2026-03-03."


def test_the_nights_marks_are_the_schedule_as_it_was_when_the_plan_was_read(night):
    night["stored"] = True
    [mark] = {step.mark for step in read(et(1)).plan.steps if step.mark}
    with freeze_time(et(2)):
        assert not schedule_change.read(mark, et(2)).moved
        Game.create(game_id="0022500999", game_date=MORNING, season="2025-26", home_team="LAL", away_team="SAS",
                    status="scheduled", start_time_et=time(20, 0))
        assert schedule_change.read(mark, et(2)).moved
        assert plans._a_game_moved(mark)


def test_a_mornings_plan(night, monkeypatch):
    monkeypatch.setattr(plan_times, "in_season", lambda day: True)
    early = read(et(2), "morning", MORNING)
    assert early.plan is None and early.until == et(3, 15)
    plan = read(et(3, 15), "morning", MORNING).plan
    assert {step.pipeline for step in plan.steps} == {"live_projection", "daily_rankings", "model_score", "analyst"}
    assert plan.closes_at == et(23)
    assert read(et(1, day=6), "morning", MORNING).plan.steps == []      # the day is over
    monkeypatch.setattr(plan_times, "in_season", lambda day: False)
    assert read(et(4), "morning", MORNING).plan.steps == []


def test_what_stands_now_is_a_nights_until_the_next_games_begin(night):
    assert not nights.gone_by(NIGHT, et(23, 59)) and nights.gone_by(NIGHT, et(0, 0, day=6))     # no games on the 5th
    Game.create(game_id="0022500903", game_date=MORNING, season="2025-26", home_team="LAL", away_team="SAS",
                status="scheduled", start_time_et=time(0, 0))       # its time isn't set yet, which isn't midnight
    assert not nights.gone_by(NIGHT, et(11)) and nights.gone_by(NIGHT, et(12))
    Game.update(start_time_et=time(19, 30)).where(Game.game_id == "0022500903").execute()
    assert not nights.gone_by(NIGHT, et(19, 29)) and nights.gone_by(NIGHT, et(19, 30))
