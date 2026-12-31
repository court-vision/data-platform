"""
What a night and a morning have to run, as lists (schemas/flows.Plan), and one run of a pipeline out of one.

    read    the pipelines of a date with what each needs, or when they can be read (a night has none while its
            games are on)
    run     one of them now, and how it went in one word: done, not ready, failed or busy

What a pipeline needs stands beside it (pipelines/config.py): the ones before it, the hour its source has it.
Whether that source has it yet is the pipeline's own to say, when it is run. When each is run, how long after a
failure it is run again and when that stops are the flow's (Plan, in gofer's internal/flows/plan.go): nothing here
counts, waits or remembers, and nothing here reads what ran before.

A plan is a night's or a morning's by its date. A run by hand and a backfill are the pipeline routes', and no plan
hears of them.
"""

from __future__ import annotations

import asyncio
from datetime import date, datetime, time, timedelta, timezone
from typing import Optional

from core.eastern import at_et
from cv_core.logging import get_logger
from cv_core.nba_calendar import EASTERN
from cv_core.schedule_service import get_season_phase
from db.base import run_in_db_thread
from cv_core.db.models.nba.games import Game
from pipelines import PIPELINE_REGISTRY, run_pipeline
from pipelines.config import PipelineConfig
from pipelines.context import UNASKED
from pipelines.extractors.nba_api import NBAApiExtractor
from pipelines.gates import earliest_run_at
from schemas.common import ApiStatus
from schemas.flows import CameIn, Outcome, Plan, PlanAnswer, PlanName, PlanStep, RunAnswer, RunPipeline, Timer
from schemas.pipeline import PipelineResult
from services import flow_timers, live_games, model_tuning, post_game, schedule_change
from services.cut_runs import close_cut_runs

log = get_logger("plans")

MORNING_STARTS_ET = time(3, 15)     # after the fantasy day's turn at 3 AM ET, and the engine's rerun for it
MORNING_CLOSES_ET = time(23, 0)     # the next day starts fresh


def pipelines_of(plan: PlanName) -> list[PipelineConfig]:
    """The pipelines of a plan, each after those it follows (the registry's order)."""
    return [cls.config for cls in PIPELINE_REGISTRY.values() if cls.config.plan_name == plan]


# ------------------------------- the list ------------------------------- #


async def read(plan: PlanName, day: date) -> PlanAnswer:
    """What a night or a morning has to run."""
    now = datetime.now(timezone.utc)
    answer = await (_night(day, now) if plan == "night" else run_in_db_thread(_morning, day, now))
    log.info("plan_read", plan=plan, day=str(day), said=answer.said, until=str(answer.until or ""),
             pipelines=[step.pipeline for step in answer.plan.steps] if answer.plan else None)
    return answer


async def _night(night: date, now: datetime) -> PlanAnswer:
    """A night's, once its games are over. One whose window has gone by (nobody asked in time) has it too: each of
    its pipelines is then run once, and what still fails is named."""
    times = await run_in_db_thread(post_game.times, night, now)
    if times is None:
        return _nothing("no games that night", now)
    if times.state != "closed" and not await run_in_db_thread(_stored_final, night):
        # The scoreboard isn't asked before the games could be over: until the night's own it can still show the
        # night before, and a scoreboard on another date reads as final
        if times.state == "before":
            return PlanAnswer(said="the games can't be over yet", until=times.fallback_at)
        try:
            if not await asyncio.to_thread(NBAApiExtractor().check_all_games_final, night):
                return PlanAnswer(said="games still in progress")
        except Exception as e:
            log.error("plan_scoreboard_error", night=str(night), error=str(e)[:300])
            return PlanAnswer(said="the scoreboard couldn't be read")
    mark = await run_in_db_thread(schedule_change.mark, now)
    steps = [_step(config, night, mark) for config in pipelines_of("night")]
    return PlanAnswer(said="every game is final", plan=Plan(steps=steps, closes_at=times.closes_at))


def _stored_final(night: date) -> bool:
    """Whether live stats has every game of the night final and stored. Blocking DB."""
    return live_games.stand(night, [game.game_id for game in Game.get_games_on_date(night)]).over


def _morning(day: date, now: datetime) -> PlanAnswer:
    """A day's rankings. Its pipelines wait for the night's box scores themselves. Blocking DB."""
    if day < now.astimezone(EASTERN).date():
        return _nothing("the day is over", now)
    if not _in_season(day):
        return _nothing("out of season", now)
    if now < (starts := at_et(day, MORNING_STARTS_ET)):
        return PlanAnswer(said="the day hasn't begun", until=starts)
    steps = [_step(config, day) for config in pipelines_of("morning")]
    return PlanAnswer(said="the day has begun", plan=Plan(steps=steps, closes_at=at_et(day, MORNING_CLOSES_ET)))


def _nothing(why: str, now: datetime) -> PlanAnswer:
    return PlanAnswer(said=why, plan=Plan(steps=[], closes_at=now))


def _step(config: PipelineConfig, day: date, mark: Optional[str] = None) -> PlanStep:
    without, earliest = config.without_them_at_et, config.earliest_run_time_cst
    return PlanStep(
        pipeline=config.name,
        after=list(config.depends_on),
        without_them_at=at_et(day, without) if without is not None else None,
        not_before=earliest_run_at(day, earliest) if earliest is not None else None,
        tries=config.tries,
        retry_minutes=config.retry_minutes,
        mark=mark if config.moves_games else None,
    )


def _in_season(day: date) -> bool:
    try:
        return get_season_phase(day) == "regular"
    except (FileNotFoundError, ValueError):
        return True                         # no calendar on this box: what the pipelines find decides


# ------------------------------- one run ------------------------------- #


async def run(plan: PlanName, day: date, ask: RunPipeline) -> RunAnswer:
    """Run one pipeline now, and say how it went and what follows from it.

    Safe to ask twice, for an answer that was lost: each stores the same again, or finds it stored.
    """
    cls, now = PIPELINE_REGISTRY.get(ask.pipeline), datetime.now(timezone.utc)
    if cls is None:
        return RunAnswer(outcome="failed", said=f"this build has no pipeline {ask.pipeline}")
    if plan == "night" and cls.config.only_now and await run_in_db_thread(_gone_by, day, now):
        return RunAnswer(outcome="failed", said=f"{ask.pipeline} can only read what stands now, and {day} is gone by")
    await run_in_db_thread(close_cut_runs)
    result = await run_pipeline(ask.pipeline, nba_date=day if plan == "night" else None, options=UNASKED)
    outcome = _outcome(result)
    stored = outcome == "done" or bool(result.records_processed)
    reprice = cls.config.reprices and stored
    timed: list[Timer] = []
    came_in: Optional[CameIn] = None
    then: list[PlanStep] = []
    if stored and ask.mark is not None and await run_in_db_thread(_a_game_moved, ask.mark):
        timed = await run_in_db_thread(flow_timers.on_the_schedule, datetime.now(timezone.utc))
        reprice, came_in = True, schedule_change.TOLD
    if ask.pipeline in (model_tuning.REFIT, model_tuning.TRIAL):
        # Since the morning began, not since this run did: the answer of the one that put it in force can be lost
        reprice = await run_in_db_thread(model_tuning.went_live, at_et(day, MORNING_STARTS_ET))
    if ask.pipeline == "model_score" and outcome == "done":
        then = await run_in_db_thread(_tuning, day)
    log.info("plan_ran", plan=plan, day=str(day), pipeline=ask.pipeline, outcome=outcome, said=result.message,
             until=str(result.until or ""), reprice=reprice, then=[step.pipeline for step in then])
    return RunAnswer(outcome=outcome, said=result.message, until=result.until, reprice=reprice, timed=timed, came_in=came_in, then=then)


def _gone_by(night: date, now: datetime) -> bool:
    """Whether what stands now is no longer how a night left it: the next day's games have begun, or that day is over.
    Blocking DB."""
    after = night + timedelta(days=1)
    first = live_games.first_start(after)
    return now.astimezone(EASTERN).date() > after or (first is not None and now >= first)


def _outcome(result: PipelineResult) -> Outcome:
    if result.status == ApiStatus.SKIPPED:
        return "busy"
    if result.status == ApiStatus.SUCCESS:
        return "done"
    return "not_ready" if result.waiting else "failed"


def _a_game_moved(mark: str) -> bool:
    """Whether the NBA's schedule has changed since the plan was read (the game log brings games that it hadn't). Two
    pipelines share the mark, so what the first moved is passed on by the second again. Blocking DB."""
    return schedule_change.read(mark, datetime.now(timezone.utc)).moved


def _tuning(day: date) -> list[PlanStep]:
    """A refit of the model, or a refit's trial on the new nights, when the scores just stored call for one.
    Blocking: the database and the engine."""
    due = model_tuning.next_run()
    return [_step(PIPELINE_REGISTRY[due].config, day)] if due is not None else []
