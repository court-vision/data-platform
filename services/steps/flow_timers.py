"""
Every time this service's flows hold, as the database has it: what the flows service reads when it starts, and
once a day after that, to set the ones it doesn't hold (Restate's storage lost, a job that is new, a word that
never arrived). Nothing is listed that has nothing to come back for. Blocking DB, but for `timers`.

A team's times aren't here: the backend lists those. The sources aren't either: gofer's clock is what has them
read. Whether the leagues are kept yet is the flows service's to say: it leaves their times alone while they aren't.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Optional

from cv_core.nba_calendar import fantasy_day
from core.settings import settings
from db.base import run_in_db_thread
from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import PipelineBatch
from pipelines import news_claims
from pipelines.game_history import GameHistoryPipeline
from schemas.flows import Timer, Timers
from services.steps import calendar_looks, league_flow, morning_flow, plan_times, post_game

# The one news reader there is
NEWS_READER = "nba"


async def timers() -> Timers:
    """The calendar's jobs, last night and tonight, today's rankings, the news still to read, and the leagues."""
    return Timers(timers=await run_in_db_thread(_all, datetime.now(timezone.utc)))


def _all(now: datetime) -> list[Timer]:
    day = fantasy_day(now)
    return [
        _calendar("day-turn", next_day_turn(now)),
        _calendar("data-quality", calendar_looks.next_quality_look(now)),
        _calendar("preseason-market", calendar_looks.next_preseason_look(now)),
        _calendar("playoffs", calendar_looks.next_playoffs_look(last_regular_night(), now)),
        *news_to_read(now),
        *_night(day - timedelta(days=1), now),
        *day_timers(day, now),
        *league_flow.timers(now),
    ]


def day_timers(day: date, now: datetime) -> list[Timer]:
    """What a day that has begun sets: its rankings, and its night if there are games."""
    if plan_times.takes(day):
        return [*plan_times.morning(day, now), *plan_times.night(day, now)]
    morning = morning_flow.next_step(day, now)
    rankings = [Timer(object="Morning", key=day.isoformat(), due_at=morning.at)] if morning is not None else []
    return [*rankings, *_night(day, now)]


def on_the_schedule(now: datetime) -> list[Timer]:
    """This service's times that a change to the NBA's schedule can move. A night whose looks have begun has its own
    (and a plan that has begun pays no heed)."""
    day = fantasy_day(now)
    begun = not plan_times.takes(day) and PipelineBatch.started("post_game", day)
    tonight = [] if begun else _night(day, now)
    return [_calendar("day-turn", next_day_turn(now)), *tonight]


def news_to_read(now: datetime) -> list[Timer]:
    """The news reader's time, if there is anything for it to ask or to write by then: now, or when it is done
    holding off after a refusal."""
    at = news_claims.held_until(now) or now
    return [Timer(object="NewsReader", key=NEWS_READER, due_at=at)] if news_claims.idle_reason(at) is None else []


def _night(night: date, now: datetime) -> list[Timer]:
    """A night's next look, unless it has no games or is closed: now once its looks have begun, since a look
    says itself when the next one is. Before that it is the fallback, an hour after the games should have
    ended, for a night live stats never calls final."""
    if plan_times.takes(night):
        return plan_times.night(night, now)
    times = post_game.times(night, now)
    if times is None or PipelineBatch.closed("post_game", night):
        return []
    begun = PipelineBatch.started("post_game", night)
    return [Timer(object="Night", key=night.isoformat(), due_at=now if begun else max(now, times.fallback_at))]


def next_day_turn(now: datetime) -> datetime:
    return calendar_looks.next_day_turn(Game.next_game_date_after(fantasy_day(now)), now)


def last_regular_night() -> Optional[date]:
    """This season's last regular-season night, or None before its schedule is stored."""
    return GameHistoryPipeline._last_regular_night(settings.nba_season)


def _calendar(job: str, at: datetime) -> Timer:
    return Timer(object="Calendar", key=job, due_at=at)
