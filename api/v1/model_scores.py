"""
Model scores

The API behind the dashboard's /model page: how the pricing model's stored
lines did against what happened, from nba.model_scores (written each morning
by pipelines/model_score.py, read by services/model_scores.py), and what has
been tried on it (/model/ideas, which the engine keeps: services/model_ideas.py).
Takes the pipeline bearer token.

Routes:
    GET /v1/dashboard/model                       — a stretch of nights: misses, chances, groups, night by night
    GET /v1/dashboard/model/nights/{game_date}    — one night, player by player
    GET /v1/dashboard/model/ideas                 — every idea for the model, and how each did on past seasons
"""

from __future__ import annotations

import asyncio
from datetime import date
from typing import Optional

from fastapi import APIRouter, HTTPException, Query, Security

from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from schemas.model_ideas import ModelIdeasResponse
from schemas.model_scores import ModelNightResponse, ModelScorecardResponse
from services import model_ideas, model_scores

router = APIRouter(
    prefix="/dashboard/model",
    tags=["model"],
    dependencies=[Security(verify_pipeline_token)],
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
