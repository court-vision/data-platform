"""
Pre-game as a job of the calendar (services/calendar_flow.py, Backboard row `restate-flows`): each team's daily
actions and lineup alert, at the team's own times.

One job for every team. A look runs one automation on the teams it is due on now (at most eight: each is a
backend call or two that reads ESPN), daily actions before the lineup alerts, and answers when the next team
is due: now while there is more. When each automation's window is, and which days it is done for, is
services/pre_game_schedule.py's to say from the database, so a look taken again runs nothing twice.

What the database doesn't say is that a run has just failed, or found the pipeline's lock taken: the answer's
mark carries those, by team and automation, with the time each is tried again.

Told from outside when a time may have moved earlier: the backend, when a team or its settings change, and a
change to the schedule (services/schedule_change.py). With no team switched on, or no game to come, nothing
is due and only that brings a look.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Iterable, Optional

from core.eastern import clock_et
from core.logging import get_logger
from db.base import run_in_db_thread
from db.models.nba.pipeline_batch import DISPATCHED, PipelineBatch
from pipelines import run_pipeline
from schemas.common import ApiStatus
from schemas.flows import LookAnswer
from services import pre_game_schedule
from services.pre_game_schedule import AUTOMATIONS, RETRY_AFTER_FAILURE, TeamLook

log = get_logger("pre_game_flow")

TEAMS_A_LOOK = 8
# A pipeline whose lock another run holds (one started by hand) is left that long
LOCK_WAIT = timedelta(minutes=2)

# {team: {automation: not before}}
Held = dict[int, dict[str, datetime]]


async def look(due: datetime, now: datetime, mark: Optional[str]) -> LookAnswer:
    """Run the next automation that is due on any team, or say when one is."""
    held = _read(mark, now)
    looks = await run_in_db_thread(pre_game_schedule.look, None, now, None, held)
    name = next((kind for kind in AUTOMATIONS if any(kind in team.run for team in looks)), None)
    if name is None:
        return _answer("no team is due", looks, now, held)

    chosen = [team for team in looks if name in team.run][:TEAMS_A_LOOK]
    teams, day = [team.team_id for team in chosen], chosen[0].day
    batch = await run_in_db_thread(PipelineBatch.open, "pre_game", day, DISPATCHED, "dispatched",
                                   {name: {"decision": "run", "reason": "due", "teams": teams}})
    wait = RETRY_AFTER_FAILURE
    try:
        result = await run_pipeline(name, nba_date=day, options={"team_ids": teams})
        outcome = {"status": result.status, "records": result.records_processed, "partial": result.partial}
        if result.status == ApiStatus.SKIPPED:
            wait = LOCK_WAIT
    except Exception as e:
        log.error("pre_game_pipeline_error", pipeline=name, teams=teams, error=str(e)[:300])
        outcome = {"status": "error", "error": str(e)[:200]}
    if batch is not None:
        await run_in_db_thread(PipelineBatch.close, batch.id, {name: outcome})

    # A team the run settled is done for the day, so what holds it back holds back nothing
    later = datetime.now(timezone.utc)
    for team in teams:
        held.setdefault(team, {})[name] = later + wait
    looks = await run_in_db_thread(pre_game_schedule.look, None, later, None, held)
    return _answer(f"{name}: {outcome['status']} on teams {', '.join(map(str, teams))}", looks, later, held)


def next_due(now: datetime) -> Optional[datetime]:
    """When the next team is due, now if one is, or None when none ever is. Blocking DB."""
    return _next(pre_game_schedule.look(None, now), now)


def _next(looks: Iterable[TeamLook], now: datetime) -> Optional[datetime]:
    return min((now if team.run else team.next_at for team in looks if team.run or team.next_at is not None),
               default=None)


def _answer(did: str, looks: list[TeamLook], now: datetime, held: Held) -> LookAnswer:
    at = _next(looks, now)
    log.info("pre_game_looked", did=did, next=at.isoformat() if at else None,
             teams={team.team_id: list(team.run) or (clock_et(team.next_at) if team.next_at else None) for team in looks})
    return LookAnswer(did=did, due_at=at, timed=[], mark=_mark(held))


def _mark(held: Held) -> str:
    return json.dumps({str(team): {kind: at.isoformat() for kind, at in sorted(kinds.items())}
                       for team, kinds in sorted(held.items())})


def _read(mark: Optional[str], now: datetime) -> Held:
    """What an earlier look left to try again, but for the times that have come."""
    if not mark:
        return {}
    try:
        held = {int(team): {kind: datetime.fromisoformat(at) for kind, at in kinds.items()}
                for team, kinds in json.loads(mark).items()}
    except (ValueError, TypeError, AttributeError) as e:
        log.error("pre_game_mark_unreadable", mark=mark[:200], error=str(e)[:200])
        return {}       # what failed is tried again now
    ahead = {team: {kind: at for kind, at in kinds.items() if at > now} for team, kinds in held.items()}
    return {team: kinds for team, kinds in ahead.items() if kinds}
