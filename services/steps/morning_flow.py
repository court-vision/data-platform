"""
A day's rankings as a durable flow on Restate (Backboard row `restate-flows`): what one look at a morning
does. The Calendar's day turn times it for 3:15 AM ET, and the look that stores the night's box scores
brings it forward (services/steps/night_flow.py).

    boards    the live projection (every player's line for each game left), then Court Vision's boards
              built on it and ESPN's ranks that morning
    scores    how the stored lines did on the nights since (nba.model_scores), once a morning
    analyst   the analyst's reads of the morning's news, which put its notes on the projection and the
              boards; a run that failed is tried again an hour on, at most three a morning
    tuning    a refit of the model, or a refit's trial on the new nights, on the mornings that the scores
              call for one (services/facts/model_tuning.py)

One of them a look, in that order, each a step of its own in Restate's journal. Which is next is read from
the database every time, so a look taken again does what is still to do and no more.

The boards wait for the night's box scores until 10 AM ET, and are then built on what there is.

The pricing engine is poked as soon as the boards are in, and again when the morning comes to rest with
something stored: that covers the analyst's notes, and a look whose answer never arrived. (A look that finds
nothing to run says the same however often it is asked. One that ran a pipeline can say so only once.)

The mornings from services/steps/plan_times.FROM on are run as plans instead (services/steps/plans.py).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Optional

from core.eastern import at_et, clock_et
from cv_core.nba_calendar import EASTERN
from core.settings import settings
from db.base import run_in_db_thread
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines import analyst, run_pipeline
from pipelines.context import UNASKED
from pipelines.daily_rankings import WAIT_UNTIL_HOUR_ET, stored_on
from schemas.common import ApiStatus
from schemas.flows import Look, LookAnswer, Timer
from schemas.pipeline import PipelineResult
from services.facts import model_tuning
from services.steps import plan_times, post_game
from services.facts.cut_runs import close_cut_runs
from cv_core.schedule_service import get_season_phase

STARTS_AT_ET = time(3, 15)                  # after the fantasy day's turn at 3 AM ET, and the engine's rerun for it
LAST_TRY_AT_ET = time(23, 0)                # nothing is timed later than this: the next day starts fresh

LOCK_WAIT = timedelta(minutes=5)            # another run holds the pipeline's lock, and leaves no run of ours
BOARDS_RETRY = timedelta(minutes=15)        # after a run that couldn't build the boards
RANKS_RETRY = timedelta(minutes=30)         # after a run that couldn't read ESPN's ranks, with the boards in
ANALYST_RUNNING_WAIT = timedelta(minutes=10)
ANALYST_RETRY = timedelta(hours=1)
ANALYST_TRIES = 3

ENGINE_READS = ("live_projection", "daily_rankings", analyst.NAME)     # what each stores moves the engine's prices


def timer(day: date, now: datetime) -> Timer:
    """The morning's time: when the day starts, or now once it has."""
    if plan_times.takes(day):
        return plan_times.timer("morning", day, max(now, at_et(day, STARTS_AT_ET)))
    return Timer(object="Morning", key=day.isoformat(), due_at=max(now, at_et(day, STARTS_AT_ET)))


@dataclass(frozen=True)
class Step:
    """What a morning does next, and when: one of "boards", "scores", "analyst" and "tuning"."""

    what: str
    at: datetime
    runs: Optional[str] = None      # the tuning's pipeline: which of its two


async def look(day: date, req: Look) -> LookAnswer:
    """One look at a day's rankings: run its next step, or say when there is one."""
    if plan_times.takes(day):
        return plan_times.hand_over("morning", day)
    now = datetime.now(timezone.utc)
    await run_in_db_thread(close_cut_runs)
    step = await run_in_db_thread(next_step, day, now)
    if step is None or step.at > now:
        did = f"nothing to run until {clock_et(step.at)} ({step.what})" if step else "nothing is left to do"
        return LookAnswer(did=did, due_at=step.at if step else None, timed=[],
                          reprice=await run_in_db_thread(_stored_any, day, now))
    result = await (run_pipeline(step.runs, options=UNASKED) if step.runs else _RUNS[step.what]())
    # The next look says what follows, a failure included; a run that lost the lock left no trace to go by
    due_at = datetime.now(timezone.utc) + (LOCK_WAIT if result.status == ApiStatus.SKIPPED else timedelta(0))
    return LookAnswer(did=f"{step.what}: {result.status} ({result.message})", due_at=due_at, timed=[],
                      reprice=result.status == ApiStatus.SUCCESS
                      and (step.what == "boards" or step.what == "tuning" and await run_in_db_thread(model_tuning.went_live, now)))


def next_step(day: date, now: datetime) -> Optional[Step]:
    """What the morning does next, or None when nothing is left of it. Blocking DB."""
    today = now.astimezone(EASTERN).date()
    starts = at_et(day, STARTS_AT_ET)
    if day < today or not _in_season(day):
        return None
    if now < starts:
        return Step("boards", starts)
    since = starts.astimezone(timezone.utc).replace(tzinfo=None)    # the run table counts in naive UTC

    stored = stored_on(day)
    if not stored.cv:
        return _boards(day, now, since)
    ranks = None if stored.espn else _step("boards", _after("daily_rankings", RANKS_RETRY, day, now, since))
    if ranks is not None and ranks.at <= now:
        return ranks
    if PipelineRun.count_since("model_score", since) == 0:
        return Step("scores", now)
    # What follows the boards doesn't wait for ESPN's ranks, nor the analyst for a refit
    tuning = model_tuning.next_run(starts)
    left = [_analyst(day, now, since), ranks, Step("tuning", now, tuning) if tuning else None]
    return min((step for step in left if step is not None), key=lambda step: step.at, default=None)


def _stored_any(day: date, now: datetime) -> bool:
    """Whether the morning has stored anything the engine reads. Blocking DB."""
    since = at_et(day, STARTS_AT_ET).astimezone(timezone.utc).replace(tzinfo=None)
    return day == now.astimezone(EASTERN).date() and (
        PipelineRun.select()
        .where(PipelineRun.pipeline_name.in_(ENGINE_READS) & (PipelineRun.status == "success")
               & (PipelineRun.started_at >= since))
        .exists()
    )


def _boards(day: date, now: datetime, since: datetime) -> Optional[Step]:
    """The boards' next try. Until 10 AM ET they wait for the night's box scores, whose own look brings
    the morning forward when it stores them."""
    until = at_et(day, time(WAIT_UNTIL_HOUR_ET))
    if now < until and not post_game.last_nights_game_logs_stored(day):
        return Step("boards", until)
    tries = [_after(name, BOARDS_RETRY, day, now, since) for name in ("live_projection", "daily_rankings")]
    return _step("boards", max(tries) if None not in tries else None)


def _analyst(day: date, now: datetime, since: datetime) -> Optional[Step]:
    """The analyst's next run of the morning, if it has one."""
    if PipelineRun.is_running(analyst.NAME):
        return Step("analyst", now + ANALYST_RUNNING_WAIT)
    if analyst.due_reason(settings.nba_season, day) is not None:
        return None                         # it has run, or there is no projection of this morning's to read against
    if PipelineRun.count_since(analyst.NAME, since) >= ANALYST_TRIES:
        return None
    return _step("analyst", _after(analyst.NAME, ANALYST_RETRY, day, now, since))


def _after(name: str, wait: timedelta, day: date, now: datetime, since: datetime) -> Optional[datetime]:
    """When a pipeline that didn't do its work runs again: `wait` after its last run of the morning, now when
    it had none, and not at all once the day is nearly over."""
    last = PipelineRun.last_run_since(name, since)
    at = max(now, last[0].replace(tzinfo=timezone.utc) + wait) if last else now
    return at if at < at_et(day, LAST_TRY_AT_ET) else None


def _step(what: str, at: Optional[datetime]) -> Optional[Step]:
    return Step(what, at) if at is not None else None


async def _build() -> PipelineResult:
    """The projection and the boards on it. The boards wait for the projection until 10 AM ET; from then on
    they are stored on what there is, and their `model` says on what."""
    projection = await run_pipeline("live_projection")
    waits = datetime.now(EASTERN).hour < WAIT_UNTIL_HOUR_ET
    if projection.status == ApiStatus.SKIPPED or (projection.status == ApiStatus.ERROR and waits):
        # Built by another run: boards built now would read yesterday's projection, and be kept for the day
        return projection
    return await run_pipeline("daily_rankings")


_RUNS = {
    "boards": _build,
    "scores": lambda: run_pipeline("model_score"),
    "analyst": lambda: run_pipeline(analyst.NAME),
}


def _in_season(day: date) -> bool:
    try:
        return get_season_phase(day) == "regular"
    except (FileNotFoundError, ValueError):
        return True                         # no calendar on this box: what the pipelines find decides
