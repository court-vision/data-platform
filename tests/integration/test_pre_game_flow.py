"""
Pre-game as the flows service runs it (services/pre_game_flow.py), against Postgres: one look runs one
automation on the teams it is due on, and the looks that follow from the answers take every team through its
day. The pipelines are faked; what they log (usr.notification_log) is what settles a team's day.

Tuesday March 3, 2026, first tip at 7 PM ET: daily actions from 4:30, a lineup alert from its own minutes.
"""

import asyncio
import json
from datetime import date, datetime, time, timedelta, timezone

import pytest
from freezegun import freeze_time

from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import PipelineBatch
from schemas.common import ApiStatus
from schemas.flows import Look
from schemas.pipeline import PipelineResult
from services import calendar_flow, pre_game_flow

pytestmark = pytest.mark.integration

DAY = date(2026, 3, 3)
ACTIONS, ALERTS = {"daily_actions_level": "act"}, {"lineup_alerts_enabled": True, "alert_minutes_before": 90}


def et(hour: int, minute: int = 0, day: int = 3) -> datetime:
    return datetime(2026, 3, day, tzinfo=timezone.utc) + timedelta(hours=hour + 5, minutes=minute)


class PreGame:
    """The Calendar's pre-game job: it keeps the mark, and looks when the last answer said."""

    def __init__(self, teams):
        self.teams, self.mark, self.ran = teams, None, []
        self.fails: set[int] = set()            # teams whose run logs a failure
        self.ends = ApiStatus.SUCCESS

    async def run_pipeline(self, name, nba_date=None, options=None):
        ids = options["team_ids"]
        self.ran.append((name, ids))
        if isinstance(self.ends, Exception):
            raise self.ends
        if self.ends == ApiStatus.SUCCESS:
            for team in ids:
                log = "lineup_alert" if name == "lineup_alerts" else name
                self.teams.settle(team, log, nba_date, "failed" if team in self.fails else "sent")
        return PipelineResult(status=self.ends, message="", started_at="", records_processed=len(ids))

    def look(self, at: datetime):
        with freeze_time(at):
            answer = asyncio.run(calendar_flow.look("pre-game", Look(due_at=at, mark=self.mark)))
        self.mark = answer.mark
        return answer

    def run(self, at: datetime, until: datetime):
        while at is not None and at <= until:
            answer = self.look(at)
            at = answer.due_at
        return answer


@pytest.fixture
def pre_game(teams, monkeypatch):
    for n, day in enumerate((DAY, DAY + timedelta(days=1))):
        Game.create(game_id=f"002250080{n}", game_date=day, season="2025-26", home_team="HOU", away_team="SAS",
                    start_time_et=time(19 + n))
    job = PreGame(teams)
    monkeypatch.setattr(pre_game_flow, "run_pipeline", job.run_pipeline)
    return job


def test_each_automation_runs_at_its_own_time_and_the_next_look_is_the_next_days(pre_game, teams):
    teams.add(1, account={**ACTIONS, **ALERTS})
    teams.add(2, account=ALERTS, alert_minutes_before=30)
    teams.add(3)
    teams.add(4, account=ACTIONS, provider="yahoo")
    waits = pre_game.look(et(9))
    assert (waits.did, waits.due_at) == ("no team is due", et(16, 30)) and pre_game.ran == []
    last = pre_game.run(waits.due_at, until=et(23))
    assert pre_game.ran == [("daily_actions", [1]), ("lineup_alerts", [1]), ("lineup_alerts", [2])]
    assert last.did == "lineup_alerts: success on teams 2" and last.due_at == et(17, 30, day=4)
    assert not last.reprice and last.timed == []

    [first, *rest] = PipelineBatch.select().order_by(PipelineBatch.triggered_at)
    assert first.category == "pre_game" and first.completed_at is not None and len(rest) == 2
    assert first.pipelines["daily_actions"]["teams"] == [1] and first.pipelines["daily_actions"]["status"] == "success"


def test_what_is_due_together_runs_eight_teams_a_look_daily_actions_first(pre_game, teams):
    for team in range(1, 11):
        teams.add(team, account={**ACTIONS, "lineup_alerts_enabled": True, "alert_minutes_before": 150})
    pre_game.run(et(16, 30), until=et(16, 40))
    assert pre_game.ran == [("daily_actions", list(range(1, 9))), ("daily_actions", [9, 10]),
                            ("lineup_alerts", list(range(1, 9))), ("lineup_alerts", [9, 10])]


def test_a_team_that_failed_is_tried_again_in_15_minutes_and_holds_up_nobody(pre_game, teams):
    teams.add(1, account=ACTIONS)
    teams.add(2, account=ACTIONS)
    pre_game.fails = {1}
    answer = pre_game.look(et(16, 30))
    assert pre_game.ran == [("daily_actions", [1, 2])] and answer.due_at == et(16, 45)
    # A word from outside brings a look before that: it has nothing to do, and the hold stands
    between = pre_game.look(et(16, 35))
    assert between.did == "no team is due" and between.due_at == et(16, 45)
    pre_game.fails = set()
    done = pre_game.look(et(16, 45))
    assert pre_game.ran[1:] == [("daily_actions", [1])] and done.due_at == et(17, 30, day=4)


def test_teams_that_keep_failing_slowly_hold_up_nobody(pre_game, teams):
    """A look at eight teams can take longer than a retry waits, so the ones that failed are due again after it."""
    for team in range(1, 18):
        teams.add(team, account=ACTIONS)
    teams.add(20, account={"lineup_alerts_enabled": True, "alert_minutes_before": 150})
    teams.add(21, account={**ACTIONS, "lineup_alerts_enabled": True, "alert_minutes_before": 150})
    pre_game.fails = {*range(1, 18), 21}
    for n in range(6):
        pre_game.look(et(16, 30 + 16 * n))
    assert pre_game.ran == [
        ("daily_actions", [1, 2, 3, 4, 5, 6, 7, 8]), ("daily_actions", [9, 10, 11, 12, 13, 14, 15, 16]),
        ("daily_actions", [1, 2, 3, 4, 5, 6, 17, 21]),                  # what hasn't run, then what failed first
        ("lineup_alerts", [20, 21]),
        ("daily_actions", [7, 8, 9, 10, 11, 12, 13, 14]), ("daily_actions", [1, 2, 3, 4, 5, 6, 15, 16]),
    ]


def test_tries_end_with_the_window(pre_game, teams):
    teams.add(1, account=ACTIONS)
    pre_game.fails = {1}
    last = pre_game.run(et(18, 25), until=et(23))
    assert len(pre_game.ran) == 3 and last.due_at == et(17, 30, day=4)          # 18:25, 18:40, 18:55


def test_a_pipeline_that_raised_or_found_its_lock_taken_is_an_answer_too(pre_game, teams):
    teams.add(1, account=ACTIONS)
    pre_game.ends = RuntimeError("the pool is empty")
    assert pre_game.look(et(16, 30)).due_at == et(16, 45)
    pre_game.ends = ApiStatus.SKIPPED
    assert pre_game.look(et(16, 45)).due_at == et(16, 47)
    pre_game.ends = ApiStatus.SUCCESS
    assert pre_game.look(et(16, 47)).due_at == et(17, 30, day=4)


def test_a_look_taken_again_runs_only_what_is_left(pre_game, teams):
    """The answer was lost: the object asks again with the mark it had, and the day's log says who is done."""
    teams.add(1, account=ACTIONS)
    pre_game.look(et(16, 30))
    pre_game.mark = None
    again = pre_game.look(et(16, 31))
    assert again.did == "no team is due" and len(pre_game.ran) == 1


def test_with_nothing_switched_on_or_no_game_to_come_nothing_is_due(pre_game, teams):
    teams.add(3)
    answer = pre_game.look(et(16, 30))
    assert answer.due_at is None and json.loads(answer.mark) == {}
    teams.add(1, account=ACTIONS)
    Game.delete().execute()
    assert pre_game.look(et(16, 30)).due_at is None and pre_game.ran == []


def test_a_mark_that_cant_be_read_counts_as_none(pre_game, teams):
    teams.add(1, account=ACTIONS)
    for mark in ("not json", "[1]", '{"1": {"daily_actions": "soon"}}'):
        pre_game.mark = mark
        assert pre_game.look(et(9)).due_at == et(16, 30)
