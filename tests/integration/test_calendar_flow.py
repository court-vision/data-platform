"""
The calendar's jobs (services/calendar_flow.py) and the times the flows service reads when it starts
(services/flow_timers.py), against Postgres.
"""

import asyncio
from datetime import date, datetime, time, timedelta, timezone

import pytest
from freezegun import freeze_time

from db.base import db
from db.models.data_quality_run import DataQualityRun
from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import ALL_SKIPPED, WINDOW_CLOSED, PipelineBatch
from pipelines import news_claims
from schemas.common import ApiStatus
from schemas.flows import Look, Timer
from schemas.pipeline import PipelineResult
from services import calendar_flow, flow_timers, morning_flow

pytestmark = pytest.mark.integration

DAY = date(2026, 3, 5)
LAST_REGULAR = date(2026, 4, 12)


def et(hour: int, minute: int = 0, day: int = 5) -> datetime:
    return datetime(2026, 3, day, hour, minute, tzinfo=timezone.utc) + timedelta(hours=5)


class Ran(list):
    """The pipelines a look ran, in order. `stores[name]`: what that one writes."""

    def __init__(self):
        super().__init__()
        self.stores = {}


@pytest.fixture
def calendar(integration_db, teams, monkeypatch):
    db.create_tables([DataQualityRun], safe=True)
    for model in (PipelineBatch, DataQualityRun, Game):
        model.delete().execute()
    for n, (day, tip) in enumerate([(DAY - timedelta(days=1), time(22, 0)), (DAY, time(19, 30)),
                                    (DAY + timedelta(days=1), time(19, 0))]):
        Game.create(game_id=f"002250090{n}", game_date=day, season="2025-26", home_team="BOS", away_team="NYK",
                    status="scheduled", start_time_et=tip)
    ran = Ran()

    async def run_pipeline(name, nba_date=None):
        ran.append((name, nba_date))
        ran.stores.get(name, lambda: None)()
        return PipelineResult(status=ApiStatus.SUCCESS, message="ok", started_at="")

    monkeypatch.setattr(calendar_flow, "run_pipeline", run_pipeline)
    monkeypatch.setattr(flow_timers, "last_regular_night", lambda: LAST_REGULAR)
    monkeypatch.setattr(morning_flow, "next_step", lambda day, now: morning_flow.Step("boards", max(now, et(3, 15, day.day))))
    yield ran
    for model in (PipelineBatch, DataQualityRun, Game):
        model.delete().execute()


def _look(job: str, at: datetime, due_at: datetime | None = None, mark: str | None = None):
    with freeze_time(at):
        return asyncio.run(calendar_flow.look(job, Look(due_at=due_at, mark=mark)))


def _times(timers) -> dict:
    return {(t.object, t.key): t.due_at for t in timers}


def test_the_days_turn_reprices_and_times_the_days_morning_and_night(calendar):
    answer = _look("day-turn", et(3, 5))
    assert answer.did == "2026-03-05 has begun" and answer.reprice
    assert answer.due_at == et(3, 5, day=6)
    # The night's own look is a fallback, an hour after its games should have ended
    assert _times(answer.timed) == {("Morning", "2026-03-05"): et(3, 15), ("Night", "2026-03-05"): et(23)}


def test_with_no_game_to_come_the_day_turns_again_in_a_month(calendar):
    Game.delete().where(Game.game_date > DAY - timedelta(days=1)).execute()
    answer = _look("day-turn", et(3, 5))
    assert [t.object for t in answer.timed] == ["Morning"]
    assert et(3, 5) + timedelta(days=29) < answer.due_at < et(3, 5) + timedelta(days=32)


def test_the_morning_check_runs_once_a_morning(calendar, monkeypatch):
    checks = []

    class Service:
        def run_checks(self, names, triggered_by):
            checks.append((names, triggered_by))
            run = DataQualityRun.start_run(triggered_by=triggered_by)
            run.mark_completed(40, 39, 1)
            return run

    monkeypatch.setattr(calendar_flow, "DataQualityService", Service)
    with freeze_time(et(6, 50)):
        DataQualityRun.start_run(triggered_by="manual").mark_completed(40, 40, 0)    # a person's isn't the morning's
    with freeze_time(et(6, 59)):
        DataQualityRun.start_run(triggered_by="gofer")        # a restart cut this one short
    first = _look("data-quality", et(7), due_at=et(7))
    assert first.did == "39 of 40 checks passed" and first.due_at == et(7, day=6)
    again = _look("data-quality", et(7, 3), due_at=et(7))      # the answer was lost, or the clock's job ran too
    assert again.did == "this morning's check has run" and again.due_at == et(7, day=6)
    _look("data-quality", et(7, day=6), due_at=et(7, day=6))
    assert checks == [(None, "gofer")] * 2


def test_the_preseason_market_runs_the_two_that_build_on_each_other(calendar):
    at = datetime(2026, 9, 1, 11, tzinfo=timezone.utc)
    answer = _look("preseason-market", at)
    assert calendar == [("preseason_market", at.date()), ("cv_projection", at.date())] and answer.reprice
    assert answer.due_at == at + timedelta(days=1)


def test_a_look_that_comes_late_is_for_the_morning_it_was_due(calendar):
    due = datetime(2026, 10, 31, 11, tzinfo=timezone.utc)      # the window's last day, taken two days on
    answer = _look("preseason-market", due + timedelta(days=2), due_at=due)
    assert calendar == [("preseason_market", due.date()), ("cv_projection", due.date())]
    assert answer.due_at == datetime(2027, 8, 15, 11, tzinfo=timezone.utc)


def test_the_playoffs_run_the_bracket_and_then_the_box_scores(calendar):
    at = datetime(2026, 4, 20, 6, tzinfo=timezone.utc)
    noted = _look("playoffs", at)                 # the season's first
    assert (noted.did, noted.due_at) == ("noted the schedule", at) and calendar == []
    answer = _look("playoffs", at, due_at=noted.due_at, mark=noted.mark)
    # 2 AM ET is still the night before's, whose box scores these are
    assert calendar == [("playoff_bracket", None), ("game_history", date(2026, 4, 19))] and answer.due_at == at + timedelta(days=1)


def test_a_playoff_game_the_schedule_hadnt_is_followed_by_what_is_timed_by_it(calendar, teams):
    teams.dime(5)
    teams.add(9, account={"lineup_alerts_enabled": True, "alert_minutes_before": 60})
    at = datetime(2026, 4, 20, 6, tzinfo=timezone.utc)             # 2 AM ET on the 20th, EDT
    quiet = _look("playoffs", at, mark=_look("playoffs", at).mark)
    assert not quiet.reprice and quiet.timed == [] and quiet.mark

    calendar.stores["game_history"] = lambda: Game.create(
        game_id="0042500101", game_date=date(2026, 4, 22), season="2025-26", home_team="BOS", away_team="MIA",
        start_time_et=time(19))
    told = _look("playoffs", at + timedelta(days=1), mark=quiet.mark)
    assert told.reprice and told.mark != quiet.mark
    assert _times(told.timed) == {
        ("Calendar", "day-turn"): datetime(2026, 4, 21, 7, 5, tzinfo=timezone.utc),
        ("Calendar", "pre-game"): datetime(2026, 4, 22, 22, tzinfo=timezone.utc),
        ("Team", "5"): at + timedelta(days=1),
    }


def test_the_pre_game_job_is_the_calendars_too(calendar, teams):
    teams.add(9, account={"daily_actions_level": "act"})
    answer = _look("pre-game", et(12), mark="{}")
    assert (answer.did, answer.due_at, answer.mark) == ("no team is due", et(17), "{}")


def test_outside_its_stretch_a_job_only_says_when_that_opens(calendar):
    assert _look("preseason-market", et(6)).due_at == datetime(2026, 8, 15, 11, tzinfo=timezone.utc)
    assert _look("playoffs", et(1)).due_at == datetime(2026, 4, 14, 6, tzinfo=timezone.utc)
    assert calendar == []


def test_every_time_that_is_set_can_be_read_back(calendar):
    with freeze_time(et(1)):                                   # last night's looks are going on
        PipelineBatch.open("post_game", DAY - timedelta(days=1), ALL_SKIPPED, "waiting")
        before = _times(asyncio.run(flow_timers.timers()).timers)
    assert before == {
        ("Calendar", "day-turn"): et(3, 5),
        ("Calendar", "data-quality"): et(7),
        ("Calendar", "preseason-market"): datetime(2026, 8, 15, 11, tzinfo=timezone.utc),
        ("Calendar", "playoffs"): datetime(2026, 4, 14, 6, tzinfo=timezone.utc),
        ("Morning", "2026-03-04"): et(1),                      # 1 AM is still the day before's
        ("Night", "2026-03-04"): et(1),
    }
    with freeze_time(et(12)):
        PipelineBatch.open("post_game", DAY - timedelta(days=1), WINDOW_CLOSED, "complete")
        after = _times(asyncio.run(flow_timers.timers()).timers)
    assert ("Night", "2026-03-04") not in after
    assert after["Night", "2026-03-05"] == et(23) and after["Morning", "2026-03-05"] == et(12)


def test_a_team_with_something_on_and_news_to_read_are_read_back_too(calendar, teams, monkeypatch):
    monkeypatch.setattr(flow_timers.news_claims, "idle_reason", lambda now=None: None)
    teams.add(9, account={"daily_actions_level": "act"})
    with freeze_time(et(12)):
        timers = _times(asyncio.run(flow_timers.timers()).timers)
    assert timers["Calendar", "pre-game"] == et(17) and timers["NewsReader", "nba"] == et(12)


def test_a_reader_that_holds_off_is_read_back_for_when_it_asks_again(calendar, monkeypatch):
    left = [None]

    def idle_reason(now=None):
        return "held_after_http_402" if news_claims.held(now) else left[0]

    monkeypatch.setattr(news_claims, "idle_reason", idle_reason)
    until = news_claims.hold("http_402", et(12))
    try:
        assert flow_timers.news_to_read(et(12)) == [Timer(object="NewsReader", key="nba", due_at=until)]
        left[0] = "nothing_unread"
        assert flow_timers.news_to_read(et(12)) == []
    finally:
        news_claims.release()
