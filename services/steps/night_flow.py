"""
A game night as a durable flow on Restate (Backboard row `restate-flows`): what one look at a night does.

    gofer's clock  ->  Night/{date}/state   every game is final (live stats says so)
    flows          ->  here, a look         one post-game pipeline runs, or the answer says when one may
    ...                                     until a look finds them all done, or the window over: closed

A look runs one pipeline and answers now as its next time, so each pipeline is a step of its own in
Restate's journal, with its own time and outcome, and nothing runs in this service's background: a deploy
in the middle of a night costs the pipeline it caught, which the next look finds failed and runs again.
What a pipeline is let run by is the database's to say (services/steps/post_game.py, services/facts/gates.py), and
every look reads it again.

Two things follow from a night, each once: the pricing engine is poked when its game log and season lines
are in, and the morning after gets its time, 3:15 AM ET or now if that has gone by (a morning waiting for
the box scores is brought forward by it). And when one of the night's pipelines has moved a game on the
schedule, what is timed by it is told (services/facts/schedule_change.py). An answer can be lost, so each look
tells what no answer has yet, the one that closes the night and any after it included.

The nights from services/steps/plan_times.FROM on are run as plans instead (services/steps/plans.py).

A run by hand and a backfill are the post-game route's (api/v1/pipelines.py), which has no part in this: a look
finds in the database what one of them did.
"""

from __future__ import annotations

import asyncio
import functools
from datetime import date, datetime, timedelta, timezone

from core.eastern import clock_et
from cv_core.logging import get_logger
from db.base import run_in_db_thread
from db.models.nba.pipeline_batch import ALL_SKIPPED, DISPATCHED, PipelineBatch
from pipelines import run_pipeline
from sources.nba_api import NBAApiExtractor
from services.facts.gates import POST_GAME_RETRY
from schemas.common import ApiStatus
from schemas.flows import Look, LookAnswer, NightMemory
from services.steps import flow_timers, morning_flow, plan_times, post_game
from services.facts import schedule_change
from services.facts.cut_runs import close_cut_runs
from services.facts.espn_watermark import probe_espn_watermark

log = get_logger("night_flow")

# A pipeline whose lock another run holds (one started by hand) is left that long
LOCK_WAIT = timedelta(minutes=2)


async def look(night: date, req: Look) -> LookAnswer:
    """One look at one night, and what its pipelines have changed that hasn't been told."""
    if plan_times.takes(night):
        return plan_times.hand_over("night", night)
    now = datetime.now(timezone.utc)
    memory = req.night or NightMemory()
    times = await run_in_db_thread(post_game.times, night, now)
    if times is None:
        return _closed(memory, "no games that night")
    answer = await _look(night, times, memory, now)
    if memory.schedule is None:
        return answer       # none has run yet: the first is run by a look that has the schedule's mark
    return await _schedule(await _box_scores(night, times, answer))


async def _look(night: date, times: post_game.NightTimes, memory: NightMemory, now: datetime) -> LookAnswer:
    """Run the next pipeline that is due, or say when one is, or close the night."""
    if await run_in_db_thread(PipelineBatch.closed, "post_game", night):
        return _closed(memory, "the night is closed already")
    if times.state == "closed":
        return await _close(night, times, memory, "its window has closed")

    if not (memory.final or await run_in_db_thread(PipelineBatch.started, "post_game", night)):
        waits = await _not_final(night, times, now)
        if waits is not None:
            return waits
    memory = memory.model_copy(update={"final": True})

    await run_in_db_thread(close_cut_runs)
    observe = functools.cache(probe_espn_watermark)
    found = await run_in_db_thread(post_game.look_at, night, times.since, observe, now)
    for name, decision in found.decisions.items():
        log.info("post_game_pipeline_decision", pipeline=name, nba_date=str(night), **decision)

    if found.run and memory.schedule is None:
        # Kept before a pipeline that may move a game writes, so a lost answer loses no change
        noted = await run_in_db_thread(schedule_change.mark, now)
        return LookAnswer(did="noted the schedule", due_at=now, timed=[],
                          night=memory.model_copy(update={"schedule": noted}))
    if found.run:
        return await _run(night, found, memory)
    if found.complete:
        return await _close(night, times, memory, "every pipeline ran")
    reason = "time_gated" if found.time_gated else "waiting"
    await _record(night, ALL_SKIPPED, reason, found.decisions)
    at = found.next_at(times.sweep_at)
    waiting = ", ".join(sorted(found.waits)) or "the window's close"
    return LookAnswer(did=f"nothing to run until {clock_et(at)} ({waiting})", due_at=at, timed=[],
                      night=memory.model_copy(update={"batch": None}))


async def _not_final(night: date, times: post_game.NightTimes, now: datetime) -> LookAnswer | None:
    """The wait of a night live stats hasn't called final, or None when the scoreboard says it is over.

    The scoreboard isn't asked before the window opens: until the night's games it can still show the night
    before, and a scoreboard on another date reads as final. A look long before the games could be over
    waits for the fallback time; after that one is 15 minutes on.
    """
    at = min(max(now + POST_GAME_RETRY, times.fallback_at), times.sweep_at)
    if times.state == "before":
        did = "the games can't be over yet"
    else:
        try:
            if await asyncio.to_thread(NBAApiExtractor().check_all_games_final, night):
                return None
            did = "games still in progress"
        except Exception as e:
            log.error("post_game_scoreboard_error", nba_date=str(night), error=str(e)[:300])
            did = "the scoreboard couldn't be read"
    return LookAnswer(did=did, due_at=at, timed=[], night=NightMemory())


async def _run(night: date, found, memory: NightMemory) -> LookAnswer:
    """Run the first pipeline that is due. The stretch of pipelines that run one after another is one
    record (nba.pipeline_batches), opened by its first with what every pipeline was decided."""
    name = found.run[0]
    if memory.batch is None:
        batch = await _record(night, DISPATCHED, "dispatched", found.decisions)
        memory = memory.model_copy(update={"batch": batch})
    due_at = datetime.now(timezone.utc)
    try:
        result = await run_pipeline(name, nba_date=night)
        outcome = {"status": result.status, "records": result.records_processed, "partial": result.partial}
        if result.status == ApiStatus.SKIPPED:
            due_at += LOCK_WAIT
    except Exception as e:
        log.error("post_game_pipeline_error", pipeline=name, nba_date=str(night), error=str(e)[:300])
        outcome = {"status": "error", "error": str(e)[:200]}
        due_at += LOCK_WAIT    # it may have no run row, which is what paces a retry
    if memory.batch is not None:
        await run_in_db_thread(PipelineBatch.close, memory.batch, {name: outcome})
    return LookAnswer(did=f"{name}: {outcome['status']}", due_at=due_at, timed=[], night=memory)


async def _schedule(answer: LookAnswer) -> LookAnswer:
    """Pass on a change to the schedule since the night's mark (the game log brings games the schedule
    hadn't)."""
    now = datetime.now(timezone.utc)
    found = await run_in_db_thread(schedule_change.read, answer.night.schedule, now)
    if not found.moved:
        return answer
    return answer.model_copy(update={
        "reprice": True,
        "timed": [*answer.timed, *await run_in_db_thread(flow_timers.on_the_schedule, now)],
        "came_in": schedule_change.TOLD,
        "night": answer.night.model_copy(update={"schedule": found.mark}),
    })


async def _box_scores(night: date, times: post_game.NightTimes, answer: LookAnswer) -> LookAnswer:
    """Tell what reads the night's game log and season lines that they are in, the first look that finds it."""
    if answer.night.game_logs or not await run_in_db_thread(post_game.game_logs_stored, night, times.since):
        return answer
    return answer.model_copy(update={
        "reprice": True,
        "timed": [morning_flow.timer(night + timedelta(days=1), datetime.now(timezone.utc))],
        "night": answer.night.model_copy(update={"game_logs": True}),
    })


async def _close(night: date, times: post_game.NightTimes, memory: NightMemory, why: str) -> LookAnswer:
    """The night's last word: whether every pipeline has run for it. The owners hear of one that never did."""
    surveyed = await run_in_db_thread(post_game.survey, night, times.since)
    missing = post_game.missing_of(surveyed)
    if missing:
        log.error("post_game_incomplete", nba_date=str(night), missing=missing, ran=len(surveyed) - len(missing))
    await run_in_db_thread(post_game.record_close, night, surveyed)
    log.info("post_game_closed", nba_date=str(night), why=why, missing=missing)
    if missing:
        why += f"; never ran: {', '.join(missing)}"
    return await _box_scores(night, times, _closed(memory, why))


def _closed(memory: NightMemory, why: str) -> LookAnswer:
    return LookAnswer(did=f"closed: {why}", timed=[], night=memory.model_copy(update={"batch": None}))


async def _record(night: date, decision: str, reason: str, decisions: dict) -> str | None:
    batch = await run_in_db_thread(PipelineBatch.open, "post_game", night, decision, reason, decisions)
    return str(batch.id) if batch is not None else None
