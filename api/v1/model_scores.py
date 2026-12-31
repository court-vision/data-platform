"""
Model scores

The API behind the dashboard's /model page: how the pricing model's stored
lines did against what happened, from nba.model_scores (written each morning
by pipelines/model_score.py, read by services/facts/model_scores.py), every line whole
beside what happened (nba.night_lines: services/pages/model_lines.py), the
chance it gives each injury status (services/facts/status_chances.py), what has been
tried on it (/model/ideas, which the engine keeps: services/facts/model_ideas.py)
and its refits (/model/versions, from nba.model_versions: services/facts/model_versions.py).
Takes the dashboard's sign-in (core/dashboard_auth.py).

Routes:
    GET /v1/dashboard/model                       — a stretch of nights: misses, chances, groups, night by night
    GET /v1/dashboard/model/nights/{game_date}    — one night, player by player
    GET /v1/dashboard/model/lines                 — projected against actual, night by night, and the steps between
    GET /v1/dashboard/model/lines/nights/{game_date}     — the same for one night's players
    GET /v1/dashboard/model/lines/players/{player_id}    — and for one player's nights
    GET /v1/dashboard/model/status-chances        — the chance to play behind each injury status, as prices use it
    GET /v1/dashboard/model/ideas                 — every idea for the model, and how each did on past seasons
    GET /v1/dashboard/model/versions              — its numbers fitted again: each refit, and which one is priced from
    POST /v1/dashboard/model/versions/{id}/adopt  — have the engine price from a version
    POST /v1/dashboard/model/versions/{id}/drop   — go back from the version in force to the one before it
"""

from __future__ import annotations

import asyncio
from datetime import date
from typing import Callable, Optional, TypeVar

from fastapi import APIRouter, HTTPException, Query, Security

from core.dashboard_auth import signed_in
from db.base import run_in_db_thread
from schemas.model_ideas import ModelIdeasResponse
from schemas.model_lines import LineNightResponse, LinePlayerResponse, LineSeasonResponse
from schemas.model_scores import ModelNightResponse, ModelScorecardResponse
from schemas.model_status import ModelStatusChancesResponse
from schemas.model_versions import ModelVersions, ModelVersionsResponse
from services.facts import model_ideas, model_scores, model_versions, status_chances
from services.pages import model_lines
from services.clients.flows_client import poke_engine

Got = TypeVar("Got")

router = APIRouter(
    prefix="/dashboard/model",
    tags=["model"],
    dependencies=[Security(signed_in)],
)

# A regular season is under six months
MAX_DAYS = 200


@router.get("", response_model=ModelScorecardResponse)
async def get_model_scorecard(
    days: Optional[int] = Query(None, ge=1, le=MAX_DAYS, description="Days through the newest scored night. "
                                                                    "Omit for the whole season."),
    ahead: int = Query(0, description="How many days before each night its lines were stored: 0, 7 or 28"),
) -> ModelScorecardResponse:
    """
    How far off the model's lines were (points, minutes, every stat), whether
    they ran high or low and by how much more than luck, how often players
    given each chance to play did, the same for each group of players, and
    what has been wrong for long enough to call out.
    """
    if ahead not in model_scores.DAYS_AHEAD:
        raise HTTPException(422, f"ahead is one of {', '.join(map(str, model_scores.DAYS_AHEAD))}")
    data = await run_in_db_thread(model_scores.build_scorecard, days, ahead)
    if not data.available:
        message = "No night has been scored yet"
    else:
        message = f"{data.played:,} lines over {data.nights} {'night' if data.nights == 1 else 'nights'}"
    return ModelScorecardResponse(status="success", message=message, data=data)


@router.get("/nights/{game_date}", response_model=ModelNightResponse)
async def get_model_night(game_date: date) -> ModelNightResponse:
    """Every player of one night: what that morning's row said of him, and what he did."""
    data = await run_in_db_thread(model_scores.build_night, game_date)
    if data is None:
        raise HTTPException(404, f"{game_date} has not been scored")
    played = sum(1 for player in data.players if player.had_points is not None)
    return ModelNightResponse(status="success", message=f"{played} played of {len(data.players)}", data=data)


@router.get("/lines", response_model=LineSeasonResponse)
async def get_model_lines() -> LineSeasonResponse:
    """
    Every scored night of the season: what the model projected of those who
    played and what they did, summed for each stat, what the projections were
    after each step of the model, and what changed in it and when.
    """
    ideas = await asyncio.to_thread(model_lines.live_ideas)
    data = await run_in_db_thread(model_lines.season, ideas)
    if data is None:
        raise HTTPException(404, "No night has been scored yet")
    return LineSeasonResponse(status="success", message=f"{len(data.nights)} nights", data=data)


@router.get("/lines/nights/{game_date}", response_model=LineNightResponse)
async def get_model_lines_night(game_date: date) -> LineNightResponse:
    """Every player of one night: his projected line, what he did, and the steps between."""
    data = await run_in_db_thread(model_lines.night, game_date)
    if data is None:
        raise HTTPException(404, f"{game_date} has no lines")
    return LineNightResponse(status="success", message=f"{len(data.players)} players", data=data)


@router.get("/lines/players/{player_id}", response_model=LinePlayerResponse)
async def get_model_lines_player(player_id: int) -> LinePlayerResponse:
    """One player's season: his projected line and what he did, every night his team played."""
    data = await run_in_db_thread(model_lines.player, player_id)
    if data is None:
        raise HTTPException(404, f"Player {player_id} has no line this season")
    return LinePlayerResponse(status="success", message=f"{len(data.nights)} nights", data=data)


@router.get("/status-chances", response_model=ModelStatusChancesResponse)
async def get_model_status_chances() -> ModelStatusChancesResponse:
    """
    What prices give a player with each injury status: the chance to play from
    the newest fit in use, for regulars and for everybody else, how many it
    rests on, and how the fit did against the chances set by hand.
    """
    data = await run_in_db_thread(status_chances.build)
    message = f"Fitted {data.fitted_on}" if data.fitted_on else "No fit is in use: the chances are the ones set by hand"
    return ModelStatusChancesResponse(status="success", message=message, data=data)


@router.get("/ideas", response_model=ModelIdeasResponse)
async def get_model_ideas() -> ModelIdeasResponse:
    """
    What has been tried on the model: every idea with its runs over past
    seasons, each held to the live model on the one scoreboard, and what was
    measured before there was one. The engine keeps the list, so when it can't
    be asked the answer is 503.
    """
    data, why = await asyncio.to_thread(model_ideas.ask)
    if data is None:
        raise HTTPException(503, f"The pricing engine did not tell its ideas: {why}")
    runs = sum(len(idea.runs) for idea in data.ideas)
    return ModelIdeasResponse(status="success", message=f"{len(data.ideas)} ideas, {runs} runs", data=data)


async def _engine_file() -> str:
    """The version of the file the engine carries, which its refits are read against; 503 without it."""
    try:
        return await asyncio.to_thread(model_versions.engine_file)
    except model_versions.EngineSilent as silent:
        raise HTTPException(503, f"The pricing engine did not say which model it carries: {silent}") from silent


async def _versions(file: str, message: str) -> ModelVersionsResponse:
    data: ModelVersions = await run_in_db_thread(model_versions.listing, file)
    return ModelVersionsResponse(status="success", message=message, data=data)


@router.get("/versions", response_model=ModelVersionsResponse)
async def get_model_versions() -> ModelVersionsResponse:
    """
    The model's numbers fitted again on past seasons: every refit stored, how
    it did against the version that was in force, what it moved, and which one
    the engine prices from. A refit counts only for the file the engine
    carries, so when it can't be asked for that the answer is 503.
    """
    return await _versions(await _engine_file(), "The model's versions")


async def _changed(change: Callable[..., Got], version_id: int, file: str, said: Callable[[Got], str]) -> str:
    """Make a change to which version is in force, and have the engine price again on it."""
    try:
        now = said(await run_in_db_thread(change, version_id, file))
    except model_versions.NoSuchVersion as none:
        raise HTTPException(404, str(none)) from none
    except model_versions.NotNow as refused:
        raise HTTPException(409, str(refused)) from refused
    if await poke_engine(f"model version {version_id}"):
        return f"{now}. New prices are out in a few seconds."
    return f"{now}. The engine could not be told, so it starts at its next build: press Reprice now on the Model page."


@router.post("/versions/{version_id}/adopt", response_model=ModelVersionsResponse)
async def adopt_model_version(version_id: int) -> ModelVersionsResponse:
    """
    Have the pricing engine price from a version. 409 for one that did not
    pass on past seasons, one of an older model, or the one in force.
    """
    file = await _engine_file()
    done = await _changed(model_versions.adopt, version_id, file, lambda _: f"The engine prices from version {version_id}")
    return await _versions(file, done)


@router.post("/versions/{version_id}/drop", response_model=ModelVersionsResponse)
async def drop_model_version(version_id: int) -> ModelVersionsResponse:
    """
    Go back from the version in force to the one adopted before it, or to the
    file the engine carries. 409 when it is not the one in force.
    """
    file = await _engine_file()
    done = await _changed(model_versions.drop, version_id, file, lambda before: (
        f"Back to version {before}" if before else "Back to the numbers the engine carries"
    ))
    return await _versions(file, done)
