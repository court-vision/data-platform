"""
The jobs that come round on the calendar, as a durable flow on Restate (Backboard row `restate-flows`): what
one look at a job does, by its name.

    day-turn          3:05 AM ET: the fantasy day has turned. The pricing engine prices the new day, and the
                      day's morning and night get their times
    data-quality      7:00 AM ET: the morning check, once last night's tables are due
    preseason-market  11:00 UTC each day of the draft-prep window: ESPN's draft market, then our projection
    playoffs          06:00 UTC each postseason morning: the bracket, then the postseason's box scores
    pre-game          when the next team's daily actions or lineup alert is due (services/pre_game_flow.py)

Each answers when it comes round next, which for a job with a season is the day that opens
(services/calendar_looks.py), so no look finds that it has nothing to do. What a look runs is decided by the
time it was for, so one that comes late does the work of its own day.
"""

from __future__ import annotations

from datetime import datetime, time, timezone
from typing import Optional

from core.eastern import at_et
from cv_core.logging import get_logger
from cv_core.nba_calendar import EASTERN, fantasy_day, nba_date_et
from db.base import run_in_db_thread
from db.models.data_quality_run import DataQualityRun
from pipelines import run_pipeline
from pipelines.gates import preseason_market_window
from schemas.flows import CalendarJob, Look, LookAnswer
from services import calendar_looks, flow_timers, pre_game_flow, schedule_change
from services.data_quality_service import DataQualityService

log = get_logger("calendar_flow")

TRIGGERED_BY = "gofer"              # the morning's own quality run: one a person asks for doesn't count for it


async def look(job: CalendarJob, req: Look) -> LookAnswer:
    """Run a job of the calendar whose time has come."""
    now = datetime.now(timezone.utc)
    return await _JOBS[job](min(req.due_at or now, now), now, req.mark)


async def _day_turn(due: datetime, now: datetime, mark: Optional[str]) -> LookAnswer:
    day = fantasy_day(now)
    return LookAnswer(did=f"{day} has begun", due_at=await run_in_db_thread(flow_timers.next_day_turn, now),
                      reprice=True, timed=await run_in_db_thread(flow_timers.day_timers, day, now))


async def _data_quality(due: datetime, now: datetime, mark: Optional[str]) -> LookAnswer:
    next_at = calendar_looks.next_quality_look(now)
    if await run_in_db_thread(_checked_since, at_et(due.astimezone(EASTERN).date(), time(0))):
        return LookAnswer(did="this morning's check has run", due_at=next_at, timed=[])
    run = await run_in_db_thread(DataQualityService().run_checks, None, TRIGGERED_BY)
    return LookAnswer(did=f"{run.passed_checks} of {run.total_checks} checks passed", due_at=next_at, timed=[])


def _checked_since(since: datetime) -> bool:
    """Whether the morning's check has run to its end: a look whose answer was lost is taken again, and one
    a restart cut short runs the checks again. Blocking DB."""
    return (DataQualityRun.select()
            .where((DataQualityRun.triggered_by == TRIGGERED_BY)
                   & DataQualityRun.completed_at.is_null(False)
                   & (DataQualityRun.started_at >= since.astimezone(timezone.utc).replace(tzinfo=None)))
            .exists())


async def _preseason_market(due: datetime, now: datetime, mark: Optional[str]) -> LookAnswer:
    next_at = calendar_looks.next_preseason_look(now)
    morning = nba_date_et(due)              # the pipelines check the window for themselves, by the day they are given
    if not preseason_market_window(morning).run:
        return LookAnswer(did="outside the draft-prep window", due_at=next_at, timed=[])
    # Player profiles have run on their own clock, five minutes before
    market = await run_pipeline("preseason_market", nba_date=morning)
    projection = await run_pipeline("cv_projection", nba_date=morning)
    return LookAnswer(did=f"preseason_market: {market.status}, cv_projection: {projection.status}", due_at=next_at,
                      reprice=True, timed=[])


async def _playoffs(due: datetime, now: datetime, mark: Optional[str]) -> LookAnswer:
    last_regular = await run_in_db_thread(flow_timers.last_regular_night)
    next_at = calendar_looks.next_playoffs_look(last_regular, now)
    if not calendar_looks.in_postseason(last_regular, due):
        return LookAnswer(did="not a postseason morning", due_at=next_at, timed=[])
    if mark is None:        # the season's first: kept before anything is written, so a lost answer loses nothing
        return LookAnswer(did="noted the schedule", due_at=due, timed=[],
                          mark=await run_in_db_thread(schedule_change.mark, now))
    bracket = await run_pipeline("playoff_bracket")
    history = await run_pipeline("game_history", nba_date=nba_date_et(due))    # it checks for itself too
    did = f"playoff_bracket: {bracket.status}, game_history: {history.status}"
    # The box scores bring the games they are of, where the schedule hadn't them
    found = await run_in_db_thread(schedule_change.read, mark, now)
    return LookAnswer(did=did, due_at=next_at, reprice=found.moved,
                      timed=await run_in_db_thread(schedule_change.follows, now) if found.moved else [], mark=found.mark)


_JOBS = {
    "day-turn": _day_turn,
    "data-quality": _data_quality,
    "preseason-market": _preseason_market,
    "playoffs": _playoffs,
    "pre-game": pre_game_flow.look,
}
