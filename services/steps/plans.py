"""
What a night and a morning have to run, as lists (schemas/flows.Plan), and one run of a pipeline out of one.

    read    the pipelines of a date with what each needs, or when they can be read (a night has none while its
            games are on)
    run     one of them now, and how it went in one word: done, not ready, failed or busy

What a pipeline needs stands beside it (pipelines/config.py): the ones before it, the hour its source has it.
Whether that source has it yet is the pipeline's own to say, when it is run. When each is run, how long after a
failure it is run again and when that stops are the flow's (Plan, in gofer's internal/flows/plan.go): nothing here
counts, waits or remembers, and nothing here reads what ran before.

A plan is a night's or a morning's by its date, and there is one of each. A backfill is a list of its own beside the
night's: what can still be read of a past night, run once more because somebody asked (the Data page's button, which
is POST /v1/internal/pipelines/post-game). One pipeline run by hand is its own route's, and no plan hears of it.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo

from core.eastern import at_et
from cv_core.logging import get_logger
from cv_core.nba_calendar import EASTERN
from db.base import run_in_db_thread
from cv_core.db.models.nba.games import Game
from pipelines import PIPELINE_REGISTRY, run_pipeline, takes
from pipelines.config import PipelineConfig
from pipelines.context import UNASKED
from sources.nba_api import NBAApiExtractor
from services.facts.gates import earliest_run_at
from schemas.common import ApiStatus
from schemas.flows import CameIn, Outcome, Plan, PlanAnswer, PlanName, PlanStep, RunAnswer, RunPipeline, Timer
from schemas.pipeline import PipelineResult
from services.steps import flow_timers, live_games, plan_times, post_game
from services.facts import model_tuning, nights, schedule_change
from services.facts.cut_runs import close_cut_runs

log = get_logger("plans")

# How long a backfill tries again what failed. Its sources have had a night's numbers for long, so it waits for nothing
BACKFILL_TRIES_FOR = timedelta(hours=2)
# What the pricing engine reads of a past night. A night has it told once the season's totals are in, which a backfill
# of an older one leaves out
BACKFILL_REPRICES = ("player_game_stats", "game_schedule")
DASHBOARD_TIME = ZoneInfo("America/Chicago")        # every time on the ops dashboard is Central


def pipelines_of(plan: PlanName) -> list[PipelineConfig]:
    """The pipelines of a plan, each after those it follows (the registry's order)."""
    of = "night" if plan == "backfill" else plan
    return [cls.config for cls in PIPELINE_REGISTRY.values() if cls.config.plan_name == of]


# ------------------------------- the list ------------------------------- #


async def read(plan: PlanName, day: date) -> PlanAnswer:
    """What a night, a morning or a backfill has to run."""
    now = datetime.now(timezone.utc)
    answer = await (_night(day, now) if plan == "night" else run_in_db_thread(_morning if plan == "morning" else _backfill, day, now))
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
    if not plan_times.in_season(day):
        return _nothing("out of season", now)
    if now < (starts := at_et(day, plan_times.MORNING_STARTS_ET)):
        return PlanAnswer(said="the day hasn't begun", until=starts)
    steps = [_step(config, day) for config in pipelines_of("morning")]
    return PlanAnswer(said="the day has begun", plan=Plan(steps=steps, closes_at=at_et(day, plan_times.MORNING_CLOSES_ET)))


def no_backfill(night: date, now: Optional[datetime] = None) -> Optional[str]:
    """Why a night can't be run again, in words for who asks, or None when it can. Blocking DB."""
    times = post_game.times(night, now or datetime.now(timezone.utc))
    if times is None:
        return f"There were no games on {night}."
    if times.state != "closed":
        closes = times.closes_at.astimezone(DASHBOARD_TIME)
        return f"The night of {night} runs by itself until {closes:%-I:%M %p} CT on {closes:%B} {closes.day}. Until then, run a single pipeline."
    return None


def _backfill(night: date, now: datetime) -> PlanAnswer:
    """A past night's, without what can't be read for it any more. Blocking DB."""
    if (refusal := no_backfill(night, now)) is not None:
        return _nothing(refusal, now)
    mark = schedule_change.mark(now)
    there = {config.name: config for config in pipelines_of("backfill") if takes(config.name, night)}
    steps = [_step(replace(config, depends_on=tuple(name for name in config.depends_on if name in there)), night, mark)
             for config in there.values()]      # what is left out holds nothing up
    return PlanAnswer(said="a night that is over", plan=Plan(steps=steps, closes_at=now + BACKFILL_TRIES_FOR))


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


# ------------------------------- one run ------------------------------- #


async def run(plan: PlanName, day: date, ask: RunPipeline) -> RunAnswer:
    """Run one pipeline now, and say how it went and what follows from it.

    Safe to ask twice, for an answer that was lost: each stores the same again, or finds it stored.
    """
    cls, now = PIPELINE_REGISTRY.get(ask.pipeline), datetime.now(timezone.utc)
    if cls is None:
        return RunAnswer(outcome="failed", said=f"this build has no pipeline {ask.pipeline}")
    gone_by = plan != "morning" and await run_in_db_thread(nights.gone_by, day, now)
    if gone_by and cls.config.only_now:
        return RunAnswer(outcome="failed", said=f"{ask.pipeline} can only read what stands now, and {day} is gone by")
    await run_in_db_thread(close_cut_runs)
    if plan == "backfill" and not cls.config.only_now:
        # `date_override` is how a pipeline hears that a date is asked for again: it writes over what is stored
        result = await run_pipeline(ask.pipeline, date_override=day)
    else:
        result = await run_pipeline(ask.pipeline, nba_date=None if plan == "morning" else day, options=UNASKED)
    outcome = _outcome(result)
    stored = outcome == "done" or bool(result.records_processed)
    reprice = stored and (cls.config.reprices or (plan == "backfill" and ask.pipeline in BACKFILL_REPRICES))
    timed: list[Timer] = []
    came_in: Optional[CameIn] = None
    then: list[PlanStep] = []
    if stored and ask.mark is not None and await run_in_db_thread(_a_game_moved, ask.mark):
        timed = await run_in_db_thread(flow_timers.on_the_schedule, datetime.now(timezone.utc))
        reprice, came_in = True, schedule_change.TOLD
    if ask.pipeline in (model_tuning.REFIT, model_tuning.TRIAL):
        # Since the morning began, not since this run did: the answer of the one that put it in force can be lost
        reprice = await run_in_db_thread(model_tuning.went_live, at_et(day, plan_times.MORNING_STARTS_ET))
    if ask.pipeline == "model_score" and outcome == "done":
        then = await run_in_db_thread(_tuning, day)
    log.info("plan_ran", plan=plan, day=str(day), pipeline=ask.pipeline, outcome=outcome, said=result.message,
             until=str(result.until or ""), reprice=reprice, then=[step.pipeline for step in then])
    return RunAnswer(outcome=outcome, said=result.message, until=result.until, reprice=reprice, timed=timed, came_in=came_in, then=then)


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
