"""
The switch from looks to plans (services/steps/plan_times.py): from its date on, everything that times a night or a morning
names its plan, and a look at one runs nothing.
"""

import asyncio
from datetime import date, datetime, time, timedelta, timezone

import pytest
from freezegun import freeze_time

from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import PipelineBatch
from schemas.flows import Look, NightMemory
from services.steps import calendar_flow, flow_timers, morning_flow, night_flow, plan_times

pytestmark = pytest.mark.integration

FIRST = date(2026, 3, 5)            # the first day of plans: one game, at 7:30 PM ET


def et(hour: int, minute: int = 0, day: int = 5) -> datetime:
    """Eastern standard time on that day of March 2026, as UTC."""
    return datetime(2026, 3, day, hour, minute, tzinfo=timezone.utc) + timedelta(hours=5)


@pytest.fixture
def switched(integration_db, teams, monkeypatch):
    for model in (PipelineBatch, Game):
        model.delete().execute()
    for n, (day, tip) in enumerate([(FIRST - timedelta(days=1), time(22, 0)), (FIRST, time(19, 30)),
                                    (FIRST + timedelta(days=1), time(19, 0))]):
        Game.create(game_id=f"002250090{n}", game_date=day, season="2025-26", home_team="BOS", away_team="NYK",
                    status="scheduled", start_time_et=tip)

    async def nothing_runs(name, **_):
        raise AssertionError(f"{name} was run by a look")

    monkeypatch.setattr(plan_times, "FROM", FIRST)
    monkeypatch.setattr(plan_times, "in_season", lambda day: True)
    monkeypatch.setattr(flow_timers, "last_regular_night", lambda: date(2026, 4, 12))
    for flow in (night_flow, morning_flow, calendar_flow):
        monkeypatch.setattr(flow, "run_pipeline", nothing_runs)
    yield
    for model in (PipelineBatch, Game):
        model.delete().execute()


def _times(timers) -> dict:
    return {(t.object, t.key): t.due_at for t in timers if t.object in ("Night", "Morning", "Plan")}


def _listed(at: datetime) -> dict:
    with freeze_time(at):
        return _times(asyncio.run(flow_timers.timers()).timers)


def test_the_day_of_the_switch_turns_with_its_plans(switched):
    with freeze_time(et(3, 5)):
        answer = asyncio.run(calendar_flow.look("day-turn", Look()))
    assert _times(answer.timed) == {("Plan", "morning/2026-03-05"): et(3, 15), ("Plan", "night/2026-03-05"): et(23)}


def test_the_night_before_ends_the_old_way_and_times_the_first_plan(switched, monkeypatch):
    assert _listed(et(1)) == {("Night", "2026-03-04"): et(1, 30)}
    monkeypatch.setattr(night_flow.post_game, "game_logs_stored", lambda night, since: True)
    PipelineBatch.open("post_game", FIRST - timedelta(days=1), "window_closed", "complete")
    with freeze_time(et(2)):
        told = asyncio.run(night_flow.look(FIRST - timedelta(days=1), Look(night=NightMemory(final=True, schedule="x"))))
    assert _times(told.timed)["Plan", "morning/2026-03-05"] == et(3, 15)


def test_every_time_that_is_set_can_be_read_back(switched):
    assert _listed(et(12)) == {("Plan", "morning/2026-03-05"): et(12), ("Plan", "night/2026-03-05"): et(23),
                               ("Night", "2026-03-04"): et(12)}      # a last look, which closes it
    during = _listed(et(1, day=6))                                    # still the 5th's day
    assert during["Plan", "night/2026-03-05"] == et(1, day=6)
    after = _listed(et(12, day=6))                                    # the window of the 5th has gone by
    assert after == {("Plan", "morning/2026-03-06"): et(12, day=6), ("Plan", "night/2026-03-06"): et(22, 30, day=6)}
    assert ("Plan", "morning/2026-03-06") not in _listed(et(23, 30, day=6))


def test_out_of_season_no_morning_is_asked_for(switched, monkeypatch):
    monkeypatch.setattr(plan_times, "in_season", lambda day: False)
    assert plan_times.morning(FIRST, et(12)) == []


def test_a_moved_game_moves_the_nights_plan(switched):
    Game.update(start_time_et=time(20, 30)).where(Game.game_date == FIRST).execute()
    PipelineBatch.open("post_game", FIRST, "all_skipped", "by hand")          # which counts for nothing here
    assert _times(flow_timers.on_the_schedule(et(12))) == {("Plan", "night/2026-03-05"): et(0, day=6)}


def test_a_look_an_older_build_had_timed_passes_its_time_on(switched):
    """The night live stats has just called final, and a morning under way."""
    with freeze_time(et(22, 40)):
        night = asyncio.run(night_flow.look(FIRST, Look(night=NightMemory(final=True))))
        morning = asyncio.run(morning_flow.look(FIRST, Look()))
    assert (night.due_at, _times(night.timed)) == (None, {("Plan", "night/2026-03-05"): et(22, 40)})
    assert (morning.due_at, _times(morning.timed)) == (None, {("Plan", "morning/2026-03-05"): et(22, 40)})
    assert not night.reprice and not morning.reprice
