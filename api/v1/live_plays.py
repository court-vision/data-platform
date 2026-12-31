"""
Live plays

What gofer calls for the games a live-stats answer named in `plays_due`: each
game's play-by-play is read from the NBA, kept (services/facts/game_plays.py), and what
changed is the answer, which gofer hands to the live wire. Takes the pipeline
bearer token.

Routes:
    POST /v1/internal/live-plays
"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Security

from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from schemas.common import ApiStatus
from schemas.live_plays import LivePlaysData, LivePlaysRequest, LivePlaysResponse
from services.facts import game_plays

router = APIRouter(prefix="/live-plays", tags=["live"])


@router.post("", response_model=LivePlaysResponse)
async def read_live_plays(asked: LivePlaysRequest, _: str = Security(verify_pipeline_token)) -> LivePlaysResponse:
    """
    Read the plays of these games and answer with what changed since the last
    read: new plays, corrected ones, and the ones the NBA took back, each game
    under the revision it leads to. A game whose file could not be read, or whose
    plays could not be stored, is named in `unread` and costs the others nothing. Safe to call again: a play already
    kept changes nothing.
    """
    games = sorted(set(asked.games))
    have = await run_in_db_thread(game_plays.stored_copies, games)
    reads = await asyncio.gather(*map(asyncio.wrap_future, game_plays.start_reads(games, have)))
    game_plays.pace.looked(reads)
    changes, unread = await run_in_db_thread(game_plays.keep_all, asked.game_date, reads)
    plays = sum(len(change["plays"]) for change in changes)
    return LivePlaysResponse(
        status=ApiStatus.SUCCESS if len(unread) < len(games) or not games else ApiStatus.ERROR,
        message=f"{plays} plays new or changed in {len(changes)} of {len(games)} games",
        data=LivePlaysData(changes=changes, unread=unread),
    )
