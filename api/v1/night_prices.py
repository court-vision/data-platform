"""
Night prices

What gofer calls once the pricing engine has priced the league again: the
prices of tonight's games still to come are read from the engine, and those
that moved enough to matter are kept (services/facts/night_prices.py). Takes the
pipeline bearer token.

Routes:
    POST /v1/internal/night-prices
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Security

from cv_core.logging import get_correlation_id
from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from schemas.common import ApiStatus
from schemas.model_scores import NightPricesKept, NightPricesResponse
from services.facts import night_prices
from services.checks import price_checks
from services.clients.engine_client import engine_client_from_settings

router = APIRouter(prefix="/night-prices", tags=["model"])


@router.post("", response_model=NightPricesResponse)
async def keep_night_prices(_: str = Security(verify_pipeline_token)) -> NightPricesResponse:
    """
    Keep what the engine says now of tonight's games: each player's first price
    of the day, and then every one a point or five points of chance away from
    the last one kept, until his game tips off. Nothing is asked of the engine
    before the morning's projection is stored. Once every game of the day has
    begun the answer carries `rest_until`, when the next day begins: gofer
    leaves the route alone until then. Safe to call again: a price already kept
    is not kept twice.
    """
    now = datetime.now(timezone.utc)
    asked = await run_in_db_thread(night_prices.to_price, now)
    kept, message = 0, "No game still to price"
    if asked.players:
        night = await asyncio.to_thread(engine_client_from_settings().night, asked.day, asked.players,
                                        get_correlation_id())
        if not night.available:
            raise HTTPException(503, f"The pricing engine did not price {asked.day}: {night.reason}")
        price_checks.night_priced(asked, night)
        kept = await run_in_db_thread(night_prices.keep, asked.day, night, now)
        message = f"{kept} of {len(asked.players)} prices kept"
    return NightPricesResponse(
        status=ApiStatus.SUCCESS, message=message,
        data=NightPricesKept(game_date=asked.day, players=len(asked.players), kept=kept, rest_until=asked.rest_until),
    )
