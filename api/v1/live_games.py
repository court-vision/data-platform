"""
Live games

What gofer's clock times its reads of the live games by, and the read itself. The clock decides when: it asks
which games are coming when it starts and once a day, reads each from a little before its start, naming the ones
it wants, and lets go of a game an answer calls stored. These routes hold no times, and never say "not now".
A list is the same for every sport; what a read answers is each sport's own. They take the pipeline bearer token.

Routes:
    GET  /v1/internal/live-games/{sport}         the games of tonight and the next two days
    POST /v1/internal/live-games/nba             read these NBA games now

The same read by hand, of the games that are on or about to be, is api/v1/pipelines.py's live-stats.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any, Callable, Optional

from fastapi import APIRouter, Security

from cv_core.db.models.nba.live_player_stats import LivePlayerStats
from cv_core.logging import get_logger
from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from pipelines.live_game_stats import LiveGameStatsPipeline
from schemas.common import ApiStatus
from schemas.live_stats import (
    LiveGame,
    LiveGames,
    LiveGamesAsk,
    LiveGamesResponse,
    LiveSheet,
    LiveSport,
    LiveStatsData,
    LiveStatsResponse,
)
from services.steps import live_games
from services.facts.game_plays import plays_due
from services.facts.live_sheet import live_sheet
from services.steps.night_state import night_state

router = APIRouter(tags=["live"])
log = get_logger("live_games_api")

# Each sport's list: what is on is its own to say, and when to read it the clock's
COMING: dict[str, Callable[[datetime], LiveGames]] = {"nba": live_games.coming}


@router.get("/live-games/{sport}", response_model=LiveGamesResponse)
async def list_live_games(sport: LiveSport, _: str = Security(verify_pipeline_token)) -> LiveGamesResponse:
    """
    The games of a sport to read live, tonight and in the next two days: when each starts and how it stands.

    gofer's clock asks when it starts and once a day, and times its reads by the
    answer. A day without games in nba.games is looked up in the NBA's schedule
    file, which has the preseason.
    """
    found = await run_in_db_thread(COMING[sport], datetime.now(timezone.utc))
    return LiveGamesResponse(status=ApiStatus.SUCCESS, message=f"{len(found.games)} games to come", data=found)


@router.post("/live-games/nba", response_model=LiveStatsResponse)
async def read_nba_games(ask: LiveGamesAsk, _: str = Security(verify_pipeline_token)) -> LiveStatsResponse:
    """
    Read the box scores of these NBA games into nba.live_player_stats, and
    answer with the night as the read left it.

    Called every 5 seconds by gofer's clock with the games that are on or about
    to be. A game that is stored for good isn't read again, and one that was
    moved to another day isn't read today; the answer's `games` says so.

    After a read the answer carries the night's `sheet`,
    which gofer hands to the live wire for the open screens, and names the games
    whose plays are due (`plays_due`), which gofer then asks for on their own. It
    also says where the night stands (`night`): gofer hands that to the night's
    durable flow, whose post-game work starts when every game is final and
    stored. The answer is part of this service's contract (schemas/live_stats.py).
    """
    return await read(ask.games)


async def read(games: list[str]) -> LiveStatsResponse:
    asked = await run_in_db_thread(live_games.held_to_tonight, datetime.now(timezone.utc), games)
    if not asked.read:
        standing = await _or_none("live_games_standing_failed", live_games.stand, asked.night, asked.tonight)
        return LiveStatsResponse(
            status=ApiStatus.SUCCESS,
            message=f"No game to read of the {len(games)} asked for",
            data=LiveStatsData(
                pipeline_name="live_game_stats",
                status="skipped",
                quiet=True,
                duration_seconds=0.0,
                **await _after(asked, standing),
            ),
        )

    # The pipeline is handed the night the games were held to, rather than
    # deriving its own: its rows have to carry the date everything here asks for.
    result = await LiveGameStatsPipeline().run(nba_date=asked.night, options={"games": asked.read})

    # A line nothing has written for half an hour is not live, whatever became of its game.
    finalized = await _or_none(
        "live_stats_finalize_failed", LivePlayerStats.finalize_stale_by_time, asked.night, stale_minutes=30)
    if finalized:
        log.info("live_stats_time_finalized", game_date=str(asked.night), records=finalized)

    standing = await _or_none("live_games_standing_failed", live_games.stand, asked.night, asked.tonight)
    if standing is not None and standing.over:
        log.info("live_stats_slate_final", game_date=str(asked.night), games=len(standing.games))

    # The night as this run left it, for the live wire: gofer hands it on, and the
    # wire streams what changed to the open screens (services/facts/live_sheet.py). The
    # answer is the push, so no one watches the tables. A sheet that can't be read,
    # or doesn't hold together as one (a row that fails validation), leaves the
    # run's answer as it was: the screens' own reads still find the rows.
    sheet = await _or_none("live_sheet_failed", _sheet, asked.night, asked.tonight)

    # Whose plays gofer is to ask for next, beside this beat (POST /v1/internal/live-plays).
    plays = await _or_none("plays_due_failed", plays_due, sheet.games) if sheet else None

    return LiveStatsResponse(
        status=result.status,
        message=result.message,
        data=LiveStatsData(
            pipeline_name="live_game_stats",
            status=result.status,
            records_processed=result.records_processed or 0,
            duration_seconds=result.duration_seconds,
            sheet=sheet,
            plays_due=plays or None,
            **await _after(asked, standing),
        ),
    )


async def _after(asked: live_games.Asked, standing: Optional[live_games.Standing]) -> dict[str, Any]:
    """What an answer says of the night, read or not: how each game stands, and the night with them."""
    said: dict[str, Any] = {"games_total": len(asked.tonight)}
    if standing is not None:
        said["games"] = [LiveGame(game_id=game_id, starts_at=at, stands=standing.games.get(game_id, "ahead"))
                         for game_id, at in sorted(asked.starts.items())]
        said["all_games_complete"] = bool(standing.games) and set(standing.games.values()) <= {"final", "stored"}
        if asked.scheduled:
            said["night"] = await _or_none("night_state_failed", night_state, asked.night, standing.over)
            if said["night"] is None:
                # The clock lets go of the games an answer calls stored, and the last of them is what tells the
                # night's flow that it is over. So this one says nothing of them, and is asked for again.
                del said["games"]
    return said


def _sheet(night: date, games: frozenset[str]) -> LiveSheet:
    return LiveSheet.model_validate(live_sheet(night, games))


async def _or_none(event: str, read: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """A read of the tables on a worker thread, or None when it can't be made: an answer that lacks a part is
    still an answer, and the next one has it."""
    try:
        return await run_in_db_thread(read, *args, **kwargs)
    except Exception as e:
        log.warning(event, error=f"{type(e).__name__}: {e}"[:300])
        return None
