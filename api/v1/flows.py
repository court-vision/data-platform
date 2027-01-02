"""
The steps of the durable flows on Restate that run game nights and read the outside sources (Backboard row
`restate-flows`), fantasy leagues among them (row `next-infra-project`), called by the flows service with the shared pipeline bearer token.

    POST /v1/internal/flows/nights/{night}/look      a game night: run the next post-game pipeline that is due
    POST /v1/internal/flows/mornings/{day}/look      a day's rankings: the projection and boards, the scores, the analyst
    POST /v1/internal/flows/plans/{plan}/{day}/read  what a night or a morning has to run, as a list
    POST /v1/internal/flows/plans/{plan}/{day}/run   one pipeline out of it: done, not ready, failed or busy
    POST /v1/internal/flows/calendar/{job}/look      a job of the calendar, whose day has come
    POST /v1/internal/flows/sources/{source}/look    an outside source: read it, and pass on what has changed
    POST /v1/internal/flows/leagues/{league}/look    a fantasy league: ask ESPN whether it has changed, and store what has
    POST /v1/internal/flows/news-reader/look         what the unread news says about a player's next game
    POST /v1/internal/flows/timers                   every time that is set, as the database has it

What each step takes and answers is in schemas/flows.py. These routes and models are written out in this
service's contract (api/contract.py), which the flows service's Go types are generated from: a step's
function name is what it is called there (`look_at_night`).

A look does one thing and answers when the object looks next, so what a night does is a row of steps in
Restate's journal, and nothing here waits, polls or remembers. Whatever happened is a 200 answer (a
pipeline that failed has its own run row, its own alert and a time to try again), so Restate asks again
only when the step itself could not be taken (a 5xx, a dropped connection). Each step is safe to take
twice: what was done is read from the database first.

A night and a morning are moving from a look, which works out here what runs next and when, to a plan: this service
says what there is to run, and the flow has each of it run, waited for and tried again (services/steps/plans.py).
"""

from datetime import date

from fastapi import APIRouter, Security

from cv_core.pipeline_auth import verify_pipeline_token
from schemas.common import ApiStatus
from schemas.flows import (
    CalendarJob,
    LeagueId,
    Look,
    LookAnswer,
    LookStepResp,
    PlanName,
    PlanStepResp,
    RunPipeline,
    RunStepResp,
    SourceName,
    TimersStepResp,
)
from services.steps import (
    calendar_flow,
    flow_timers,
    league_flow,
    morning_flow,
    news_reader_flow,
    night_flow,
    plans,
    source_flow,
)

router = APIRouter(prefix="/flows", tags=["flows"], dependencies=[Security(verify_pipeline_token)])


def _resp(got: LookAnswer) -> LookStepResp:
    return LookStepResp(status=ApiStatus.SUCCESS, message=got.did, data=got)


@router.post("/nights/{night}/look", response_model=LookStepResp, deprecated=True)
async def look_at_night(night: date, req: Look):
    """One look at a game night: run the next post-game pipeline that is due, or say when one is, or close
    the night."""
    return _resp(await night_flow.look(night, req))


@router.post("/mornings/{day}/look", response_model=LookStepResp, deprecated=True)
async def look_at_morning(day: date, req: Look):
    """One look at a day's rankings: build the projection and the boards, then score the nights since, then
    run the analyst, one of them a look."""
    return _resp(await morning_flow.look(day, req))


@router.post("/plans/{plan}/{day}/read", response_model=PlanStepResp)
async def read_plan(plan: PlanName, day: date):
    """The pipelines that a night, a morning or a backfill has to run and what each needs, or when they can be read."""
    got = await plans.read(plan, day)
    return PlanStepResp(status=ApiStatus.SUCCESS, message=got.said, data=got)


@router.post("/plans/{plan}/{day}/run", response_model=RunStepResp)
async def run_planned(plan: PlanName, day: date, req: RunPipeline):
    """Run one pipeline of a plan now, and say how it went."""
    got = await plans.run(plan, day, req)
    return RunStepResp(status=ApiStatus.SUCCESS, message=got.said, data=got)


@router.post("/calendar/{job}/look", response_model=LookStepResp)
async def look_at_calendar(job: CalendarJob, req: Look):
    """Run a job of the calendar whose time has come, and say when it comes round next."""
    return _resp(await calendar_flow.look(job, req))


@router.post("/sources/{source}/look", response_model=LookStepResp)
async def look_at_source(source: SourceName, req: Look):
    """Read an outside source if one of its feeds is due, store it, and pass on everything stored since the
    mark: what the engine reads, the late scratches, and what Dime hears."""
    return _resp(await source_flow.look(source, req))


@router.post("/leagues/{league}/look", response_model=LookStepResp)
async def look_at_league(league: LeagueId, req: Look):
    """Ask ESPN whether a fantasy league has changed, and store what has in our copy of it."""
    return _resp(await league_flow.look(league, req))


@router.post("/news-reader/look", response_model=LookStepResp)
async def look_at_unread_news(req: Look):
    """Ask the model what the unread news says about each player's next game, and store what it is sure of."""
    return _resp(await news_reader_flow.look(req))


@router.post("/timers", response_model=TimersStepResp)
async def read_timers():
    """Every time that is set, for the flows service to set the ones it doesn't hold."""
    return TimersStepResp(status=ApiStatus.SUCCESS, message="timers", data=await flow_timers.timers())
