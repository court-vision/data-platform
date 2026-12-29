"""
Pipeline API Routes

Endpoints for triggering data pipelines. Uses token-based authentication
(not Clerk), the one our services share. The ops dashboard's buttons come through api/v1/by_hand.py.

The /all endpoint uses a fire-and-forget pattern:
- Returns immediately with a job ID
- Pipelines run in the background
- Use /jobs/{job_id} to check status
"""

import asyncio
import re
from datetime import date, datetime, timedelta, timezone
from typing import Literal, Optional

import httpx  # noqa: TID251 GitHub's client, for a deploy by hand
from fastapi import APIRouter, Security, HTTPException, Query
from fastapi.responses import JSONResponse

from core.job_manager import (
    get_job_manager,
    PipelineJobResult as JobResultInternal,
)
from cv_core.logging import get_logger
from cv_core.nba_calendar import fantasy_day, fantasy_day_start, nba_date_et
from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from db.models.nba.pipeline_batch import DISPATCHED, PipelineBatch
from pipelines import (
    run_pipeline,
    run_all_pipelines,
    list_pipelines,
    PIPELINE_REGISTRY,
    get_pipelines_by_category,
)
from pipelines.availability import Due as AvailabilityDue, due_now as availability_due_now
from pipelines.config import PipelineCategory
from pipelines.daily_rankings import (
    WAIT_UNTIL_HOUR_ET as DAILY_RANKINGS_WAIT_UNTIL_HOUR_ET,
    now_eastern as daily_rankings_now,
    stored_on as daily_rankings_stored_on,
    today_et as daily_rankings_today,
)
from pipelines.game_logs import GAME_HISTORY_FIRST_YEAR, SEASON_TYPE_PARAMS
from pipelines.gates import tonight_since
from pipelines.news_claims import idle_reason as news_claims_idle_reason
from schemas.pipeline import (
    PipelineResponse,
    PipelineResult,
    AllPipelinesResponse,
    JobCreatedResponse,
    JobStatusResponse,
    JobListResponse,
    PipelineJobInfo,
    PipelineJobDetail,
    PipelineJobResult,
)
from schemas.common import ApiStatus
from schemas.flows import NightState
from schemas.live_stats import LiveSheet, LiveStatsData, LiveStatsResponse
from services import model_tuning, post_game
from services.flows_client import engine_told, poke_engine
from services.game_plays import plays_due
from services.live_sheet import live_sheet
from services.nfl_facts import SEASONS_FROM as FOOTBALL_FROM
from services.night_state import night_state
from cv_core.schedule_service import get_season_phase

# Every pipeline can be run by hand here, from the ops dashboard's buttons or with curl. What runs them by
# themselves is the durable flows (api/v1/flows.py); live-stats is the one route here that gofer's clock calls.
#
# The routes that ask before they run (live-stats, availability) are `async def`, so
# they run on the private process's one event loop, which they share with
# /health, the flows' looks and cron-run ingestion. Every blocking
# call in them goes to a worker thread: run_in_db_thread for Peewee,
# asyncio.to_thread for the NBA scoreboard, whose sync tenacity retry sleeps
# 2-30 s between attempts. Run inline, the live-stats gate stalled the loop
# 0.3-8 s per call on game nights: about 21 false /health 503s and slow pickup
# ticks in the week to 2026-10-13. tests/api/test_gate_routes_off_loop.py fails
# a blocking call made on the loop.
router = APIRouter(prefix="/pipelines", tags=["pipelines"])
log = get_logger("pipeline_api")

DEPLOY_DISPATCH_FAILED_CODE = "DEPLOY_DISPATCH_FAILED"
_SEASON_RE = re.compile(r"^\d{4}-\d{2}$")
# What the pricing engine reads of a post-game batch: the night's box scores, and the games ahead
POST_GAME_ENGINE_READS = (*post_game.GAME_LOG_PIPELINES, "game_schedule")


async def _tell_engine(what: str, *ran: Optional[PipelineResult]) -> None:
    """Poke the pricing engine after pipelines that wrote what it reads were run from here. The flows poke it
    after their own runs, and hear nothing of one a person starts or of a backfill. A run that another one's
    lock kept out wrote nothing; one that failed may have written part."""
    if any(result is not None and result.status != ApiStatus.SKIPPED for result in ran):
        await poke_engine(what)


async def _run_and_tell(name: str, what: str) -> PipelineResult:
    result = await run_pipeline(name)
    await _tell_engine(what, result)
    return result


@router.get("/")
async def get_available_pipelines(
    _: str = Security(verify_pipeline_token),
) -> dict:
    """
    List all available pipelines.

    Returns pipeline names, descriptions, and target tables.
    """
    return {"pipelines": list_pipelines()}


@router.post("/daily-player-stats", response_model=PipelineResponse)
async def trigger_daily_player_stats(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the daily player stats pipeline.

    Fetches game stats from NBA API and ESPN ownership data,
    then inserts into nba.player_game_stats table.
    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("player_game_stats", date_override=date)
    await _tell_engine("the game log was stored", result)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/cumulative-player-stats", response_model=PipelineResponse)
async def trigger_cumulative_player_stats(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the cumulative player stats pipeline.

    Updates season totals and rankings for players who played on the given date.
    Runs on its own, outside the post-game batch: it does not wait for the
    night's game log, and a success here after the post-game window opens
    counts as the night's run, so the batch will not run it again.
    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("player_season_stats", date_override=date)
    await _tell_engine("the season lines were stored", result)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/daily-matchup-scores", response_model=PipelineResponse)
async def trigger_daily_matchup_scores(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the daily matchup scores pipeline.

    Fetches current matchup scores for all saved teams and records
    daily snapshots for visualization.
    Pass ?date=YYYY-MM-DD to backfill a specific date.

    Direct trigger: the gate that waits for ESPN's nightly batch is the night's
    (services/post_game.py), and doesn't hold a run from here.
    """
    result = await run_pipeline("daily_matchup_scores", date_override=date)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/lineup-snapshots", response_model=PipelineResponse)
async def trigger_lineup_snapshots(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Capture exactly this NBA date's ESPN day for every league, replacing what is stored (YYYY-MM-DD). Omit for the nightly catch-up."),
) -> PipelineResponse:
    """
    Trigger the lineup snapshots pipeline.

    Captures every ESPN team's lineup for each finished scoring period
    (usr.lineup_snapshots). Production reaches it through the post-game batch,
    where it waits for daily_matchup_scores (whose ESPN gate is what waits for
    ESPN's nightly flip); this direct trigger skips that dependency.
    Pass ?date=YYYY-MM-DD to re-capture one day — the stored rows are replaced
    and any difference is logged as `lineup_snapshot_drift`.
    """
    result = await run_pipeline("lineup_snapshots", date_override=date)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/move-ledger", response_model=PipelineResponse)
async def trigger_move_ledger(
    _: str = Security(verify_pipeline_token),
) -> PipelineResponse:
    """
    Trigger the move ledger pipeline.

    Asks the backend to rebuild the move ledger (usr.move_outcomes) of every
    league with a recent lineup snapshot: each add and drop, who made it, and
    what it earned. Production reaches it through the post-game batch, after
    lineup_snapshots and player_game_stats; this direct trigger skips those
    dependencies. A rebuild replaces each league's rows, so it is safe to rerun.
    """
    result = await run_pipeline("move_ledger")
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/game-plays", response_model=PipelineResponse)
async def trigger_game_plays(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the game plays pipeline: every play of the night's games once more,
    for what the NBA has corrected since they ended, and of any earlier game of
    the season whose plays are missing or stop short (pipelines/game_plays.py).
    Part of the post-game batch; while a game is on, its plays are read by
    POST /v1/internal/live-plays instead.
    Pass ?date=YYYY-MM-DD to settle a specific night, and the season up to it.
    """
    result = await run_pipeline("game_plays", date_override=date)
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/player-advanced-stats", response_model=PipelineResponse)
async def trigger_player_advanced_stats(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the player advanced stats pipeline.

    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("player_advanced_stats", date_override=date)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/player-ownership", response_model=PipelineResponse)
async def trigger_player_ownership(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the player ownership pipeline.

    Fetches ESPN ownership percentages for all players and updates
    the nba.player_ownership table.
    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("player_ownership", date_override=date)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/player-rolling-stats", response_model=PipelineResponse)
async def trigger_player_rolling_stats(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the player rolling stats pipeline.

    Materializes L7, L14, and L30 rolling per-game averages from
    player_game_stats into nba.player_rolling_stats.
    Depends on player_game_stats having fresh data for the target date.
    Runs on its own, outside the post-game batch: it does not wait for the
    night's game log, and a success here after the post-game window opens
    counts as the night's run, so the batch will not run it again.
    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("player_rolling_stats", date_override=date)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/team-stats", response_model=PipelineResponse)
async def trigger_team_stats(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the team stats pipeline.

    Fetches season-to-date stats for all 30 NBA teams from NBA API
    (base counting stats + advanced efficiency metrics) and upserts
    to nba.team_stats.
    Runs on its own, outside the post-game batch: it does not wait for the
    night's game log, and a success here after the post-game window opens
    counts as the night's run, so the batch will not run it again.
    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("team_stats", date_override=date)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/game-schedule", response_model=PipelineResponse)
async def trigger_game_schedule(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the game schedule pipeline.

    Fetches NBA game schedule and results and upserts to nba.games.
    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("game_schedule", date_override=date)
    await _tell_engine("the schedule was read", result)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/game-start-times", response_model=PipelineResponse)
async def trigger_game_start_times(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
    source: Literal["cdn", "static"] = Query(
        "cdn",
        description="Schedule feed source: 'cdn' fetches cdn.nba.com (falls back to the static file), 'static' reads static/schedule_raw{YYYY}-{YYYY+1}.json.",
    ),
    include_preseason: bool = Query(
        False,
        description="Also upsert preseason games. Only honoured with DEVELOPMENT_MODE=true.",
    ),
) -> PipelineResponse:
    """
    Trigger the game start times pipeline.

    Loads the NBA schedule feed for settings.nba_season and upserts every
    regular-season game's tip-off time to nba.games. Used by the pre-game,
    post-game and live gates. The schedule source reads it weekly by itself, as
    ?source=cdn does (services/source_flow.py).
    """
    result = await run_pipeline(
        "game_start_times",
        date_override=date,
        options={"source": source, "include_preseason": include_preseason},
    )
    await _tell_engine("the schedule was read", result)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/player-profiles", response_model=PipelineResponse)
async def trigger_player_profiles(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the player profiles pipeline.

    Fetches biographical and position data for all active players and
    upserts to nba.players. Intended to run weekly (slow — fetches all
    active players from NBA API).
    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("player_profiles", date_override=date)
    await _tell_engine("the players' teams were read", result)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/post-game", response_model=PipelineResponse)
async def trigger_post_game(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Run every post-game pipeline for tonight now, with no gates."),
    date: Optional[date] = Query(None, description="Run them for this game date instead, a backfill (YYYY-MM-DD)."),
) -> PipelineResponse:
    """
    Run every post-game pipeline by hand, in the background: `?force=true` for tonight, `?date=YYYY-MM-DD` for
    a backfill. The answer has the job's id.

    A game night doesn't come through here. Its flow runs the same pipelines one look at a time, each once it
    is due (POST /v1/internal/flows/nights/{night}/look), and goes on doing so whatever is run here.

    Neither runs what depends on a pipeline that hasn't succeeded. For tonight that is counted from the night's
    last tip: the night this is reached for is a night things are being held, and by the date alone a game log
    that fails in this batch would leave its dependents running on last night's success (and that run would
    then count as theirs for the rest of the night). A day without games has no last tip, and a backfill is
    not tonight's: both go by the date.
    """
    from cv_core.db.models.nba.games import Game

    if not force and date is None:
        raise HTTPException(
            status_code=422,
            detail="Say what to run: ?force=true for tonight, or ?date=YYYY-MM-DD. A game night runs by itself.",
        )
    night = date or nba_date_et()
    since: Optional[datetime] = None
    if date is None:
        latest_game_time = await run_in_db_thread(Game.get_latest_game_time_on_date, night)
        if latest_game_time:
            since = tonight_since(night, latest_game_time)

    names = [cls.config.name for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)]
    job = await get_job_manager().create_job(len(names))
    batch = await run_in_db_thread(
        PipelineBatch.open, "post_game", night, DISPATCHED, "dispatched",
        {name: {"decision": "run", "reason": "forced"} for name in names}, job.job_id, True,
    )
    asyncio.create_task(  # noqa: TID251 runs asked for by hand. A deploy cuts them
        _run_pipelines_background(
            job.job_id,
            date_override=date,
            pipeline_names=names,
            nba_date=night,
            batch_id=batch.id if batch is not None else None,
            dependencies_since=since,
            after=_after_post_game,
        )
    )
    log.info("post_game_triggered", nba_date=str(night), job_id=job.job_id, pipelines=names, backfill=date is not None)
    return PipelineResponse(
        status=ApiStatus.SUCCESS,
        message=f"Post-game pipelines triggered for {night}. Job ID: {job.job_id}",
    )


async def _after_post_game(succeeded: set[str]) -> None:
    if succeeded & set(POST_GAME_ENGINE_READS):
        await poke_engine("post-game was run by hand")


@router.post("/lineup-alerts", response_model=PipelineResponse)
async def trigger_lineup_alerts(
    _: str = Security(verify_pipeline_token),
) -> PipelineResponse:
    """
    Trigger the lineup alerts pipeline.

    Asks the backend for each opted-in team's fill plan and emails it (or,
    for auto-lineup users, emails what the backend applied to ESPN).
    Self-gates based on game start times - if no games are within the
    notification window, returns immediately.

    Safe to call frequently (every 15 min); deduplication prevents
    repeat notifications.
    """
    from pipelines.lineup_alerts import LineupAlertsPipeline

    pipeline = LineupAlertsPipeline()
    result = await pipeline.run()
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/daily-actions", response_model=PipelineResponse)
async def trigger_daily_actions(
    _: str = Security(verify_pipeline_token),
) -> PipelineResponse:
    """
    Trigger the daily actions pipeline (the Daily actions row's Act level).

    Asks the backend to make each Act team's IR moves and fill its open roster
    spots with the day's best free agents, never a drop, and emails what was made.
    Self-gates: does nothing on a day without games or after the first tip.

    Safe to call frequently (every 15 min); the day's log row settles each team
    once, and a failed run is retried by the next call.
    """
    result = await run_pipeline("daily_actions")
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/news", response_model=PipelineResponse)
async def trigger_news(
    _: str = Security(verify_pipeline_token),
) -> PipelineResponse:
    """
    Trigger the news feed pipeline: ESPN's injury notes and per-player news,
    Rotowire and RealGM into nba.news_items, linked to the players and teams
    each item is about.

    No gate: each run reads its share of the sources (pipelines/news_feed.py).
    What follows a stored item isn't started here: the news source's next look
    (services/source_flow.py, every 5 minutes) finds what this run stored and
    passes it on.
    """
    result = await run_pipeline("news_feed")
    return PipelineResponse(status=result.status, message=result.message, data=result)


async def _news_claims_idle() -> Optional[str]:
    """Why the news-claims reader has nothing to ask, or None when it should run."""
    return await run_in_db_thread(news_claims_idle_reason)


@router.post("/news-claims", response_model=PipelineResponse)
async def trigger_news_claims(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Run even when nothing is unread (the dashboard's Run button)."),
) -> PipelineResponse:
    """
    Trigger the news-claims reader: a decision model (Jev, through OpenRouter)
    is asked what each new injury, availability or lineup item says about each
    of its players' next game, and the answers are stored in nba.news_claims.
    One it is sure of is written to the report log as a news claim, where it
    moves the player's verdict until the NBA's report speaks
    (pipelines/news_claims.py; NEWS_CLAIMS_LIVE=false keeps it in shadow).

    It answers when the run is done. The reader's own flow
    (services/news_reader_flow.py) runs it as items come in, and again while
    a run left work; a verdict that a run from here moved is passed on by the
    availability source's next look.
    Each request costs a little, and nothing is asked without an OpenRouter
    key, with the reader switched off, or once the month's cap is spent (the
    run is then skipped, no run row); `force` runs it anyway, and the run then
    says why it asked nothing.
    """
    if not force:
        reason = await _news_claims_idle()
        if reason:
            return PipelineResponse(status=ApiStatus.SKIPPED, message=f"Nothing to ask ({reason})")
    result = await run_pipeline("news_claims")
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/availability", response_model=PipelineResponse)
async def trigger_availability(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Poll every source now, due or not (the dashboard's Run button)."),
) -> PipelineResponse:
    """
    Trigger the availability pipeline: the NBA's injury report, ESPN's injury
    list, ESPN fantasy's injury statuses and pre-tip box scores into
    nba.availability_reports, resolved into one verdict per player and game date
    in nba.player_availability.

    Decides from the clock and the date's nba.games which sources are due (one
    query, no run row when none is) and polls only those; the rules are
    `due_sources` in pipelines/availability.py. The availability source's flow
    does the same every 2 minutes (services/source_flow.py), and its next look
    passes on what a run from here moved.
    """
    due = await _availability_due(force)
    if not due.any:
        return PipelineResponse(status=ApiStatus.SKIPPED, message="No availability source is due")
    result = await run_pipeline("availability", options=due.options())
    return PipelineResponse(status=result.status, message=result.message, data=result)


async def _availability_due(force: bool) -> AvailabilityDue:
    return await run_in_db_thread(availability_due_now, force)


@router.post("/live-stats", response_model=LiveStatsResponse)
async def trigger_live_stats(
    _: str = Security(verify_pipeline_token),
) -> LiveStatsResponse:
    """
    Read the live box scores into nba.live_player_stats, and answer with the
    night as the run left it.

    Called every 5 seconds by gofer's live-stats job while a game is on.
    Self-gates against the game schedule: returns at once, without a run, if no
    games are scheduled today, if it is more than 15 minutes before tip-off, or
    once every game is final and stored. Those answers say `quiet`, and gofer
    then asks every 15 seconds until one isn't.

    After a run the answer carries the night's `sheet` (services/live_sheet.py),
    which gofer hands to the live wire for the open screens, and names the games
    whose plays are due (`plays_due`), which gofer then asks for on their own. It
    also says where the night stands (`night`), once the games start and until the
    next day: gofer hands that to the night's durable flow, whose post-game work
    starts when every game is final and stored. The answer is part of this service's contract (schemas/live_stats.py).
    """
    import time
    from datetime import datetime, timedelta

    import pytz

    from cv_core.db.models.nba.games import Game
    from cv_core.db.models.nba.live_player_stats import LivePlayerStats
    from pipelines.extractors.nba_api import NBAApiExtractor
    from pipelines.live_game_stats import LiveGameStatsPipeline, stored_final_night

    start_time = time.monotonic()
    eastern = pytz.timezone("US/Eastern")
    now_et = datetime.now(eastern)
    game_date = nba_date_et(now_et)

    # Check if there are any games today (DB path, covers regular season + known playoff dates).
    # Off the event loop, this and every call below: see the note above `router`.
    games_today = await run_in_db_thread(Game.get_games_on_date, game_date)
    scoreboard_fallback = False

    if not games_today:
        # DB has no games for this date — may be a playoff round whose dates weren't
        # in the static schedule file (rounds 2+ are unscheduled until bracket finalizes).
        # Fall back to the live NBA scoreboard to check for actual games.
        fallback_extractor = NBAApiExtractor()
        try:
            scoreboard_games = await asyncio.to_thread(
                fallback_extractor.get_scoreboard_games, game_date
            )
        except Exception as e:
            log.warning("live_stats_scoreboard_fallback_failed", error=str(e), game_date=str(game_date))
            scoreboard_games = []

        if not scoreboard_games:
            log.info("live_stats_no_games", game_date=str(game_date))
            return LiveStatsResponse(
                status=ApiStatus.SUCCESS,
                message=f"No games scheduled for {game_date}",
                data=LiveStatsData(
                    pipeline_name="live_game_stats",
                    status="skipped",
                    quiet=True,
                    games_total=0,
                    all_games_complete=True,
                    duration_seconds=round(time.monotonic() - start_time, 3),
                ),
            )

        # Scoreboard has games not in DB — use status to gate pre-tip-off.
        # game_status: 1=scheduled, 2=in-progress, 3=final
        games_count = len(scoreboard_games)
        slate = frozenset(g["game_id"] for g in scoreboard_games)
        if all(g["game_status"] == 1 for g in scoreboard_games):
            log.info("live_stats_pregame_scoreboard_fallback", game_date=str(game_date), games=games_count)
            return LiveStatsResponse(
                status=ApiStatus.SUCCESS,
                message=f"Games haven't started yet (scoreboard fallback).",
                data=LiveStatsData(
                    pipeline_name="live_game_stats",
                    status="skipped",
                    quiet=True,
                    games_total=games_count,
                    all_games_complete=False,
                    duration_seconds=round(time.monotonic() - start_time, 3),
                ),
            )

        scoreboard_fallback = True
        log.info("live_stats_scoreboard_fallback", game_date=str(game_date), games=games_count)
    else:
        games_count = len(games_today)
        slate = frozenset(game.game_id for game in games_today)

        # Pre-tip-off gate: don't run until 15 min before first game
        earliest_start = await run_in_db_thread(Game.get_earliest_game_time_on_date, game_date)
        if earliest_start:
            now_et_naive = now_et.replace(tzinfo=None)
            earliest_dt = datetime.combine(game_date, earliest_start)
            gate_dt = earliest_dt - timedelta(minutes=15)

            if now_et_naive < gate_dt:
                log.info(
                    "live_stats_pregame",
                    game_date=str(game_date),
                    earliest_start=str(earliest_start),
                    gate_time=str(gate_dt),
                    current_time=str(now_et_naive),
                )
                return LiveStatsResponse(
                    status=ApiStatus.SUCCESS,
                    message=f"Games haven't started yet. First tip-off at {earliest_start} ET.",
                    data=LiveStatsData(
                        pipeline_name="live_game_stats",
                        status="skipped",
                        quiet=True,
                        games_total=games_count,
                        all_games_complete=False,
                        duration_seconds=round(time.monotonic() - start_time, 3),
                    ),
                )

    # Every game of the night is final and its final box score is stored (see
    # stored_final_games): a run now would re-read the same box scores and
    # rewrite the same rows, and the scoreboard check after it would say the
    # night is over. So say that without the work. Until now every poll from
    # the last final until the cron window closes at 4 AM ET did all of it:
    # 531 runs after the last final of 2026-10-12, each fetching every box
    # score and rewriting every row. No row is still live, so the finalize
    # calls below would have nothing to do either. While a row is live the
    # night cannot be over, and stored_final_night says so from that alone.
    #
    # "Every game" includes the slate gated on above. The store knows only the
    # games a run has snapshotted, so a game on tonight's schedule that no run
    # has listed would otherwise never be read: this answer skips the run that
    # would list it, so every later poll would give the same answer.
    try:
        stored = await run_in_db_thread(stored_final_night, game_date, slate)
    except Exception as e:
        # A shortcut only: if it cannot be read, the full run below is still right.
        log.warning("live_stats_stored_final_check_failed", error=str(e))
        stored = None
    if stored is not None and stored.complete:
        log.info(
            "live_stats_all_final_stored",
            game_date=str(game_date),
            games=len(stored.seen),
        )
        return LiveStatsResponse(
            status=ApiStatus.SUCCESS,
            message=f"All {len(stored.seen)} games final and stored for {game_date}",
            data=LiveStatsData(
                pipeline_name="live_game_stats",
                status="skipped",
                quiet=True,
                # The games the message names: the slate and any game a run's
                # scoreboard listed that nba.games does not have.
                games_total=len(stored.seen),
                all_games_complete=True,
                duration_seconds=round(time.monotonic() - start_time, 3),
                night=await _night_state(game_date, final=True),
            ),
        )

    # Run the pipeline
    # The pipeline is handed the date this endpoint gated on, rather than
    # deriving its own. It used to compute a *Central* 6 AM cutoff while every
    # reader of nba.live_player_stats — and this endpoint's own finalize calls
    # below — used an Eastern one, so for one hour a day the rows were written
    # under a date nothing would ask for.
    pipeline = LiveGameStatsPipeline()
    result = await pipeline.run(nba_date=game_date)

    # Check if all games are final, for the full finalize below and the answer
    nba_extractor = NBAApiExtractor()
    try:
        all_complete = await asyncio.to_thread(nba_extractor.check_all_games_final, game_date)
    except Exception as e:
        log.warning("live_stats_final_check_failed", error=str(e))
        all_complete = False

    # Time-based finalize: force any game_status=2 records with stale last_updated.
    # Runs on EVERY trigger as a safety net, not gated on check_all_games_final.
    time_finalized = await run_in_db_thread(
        LivePlayerStats.finalize_stale_by_time, game_date, stale_minutes=30
    )
    if time_finalized:
        log.info("live_stats_time_finalized", game_date=str(game_date), records=time_finalized)

    # Full finalize when scoreboard confirms all games are done
    if all_complete:
        finalized = await run_in_db_thread(LivePlayerStats.finalize_stale_games, game_date)
        if finalized:
            log.info("live_stats_finalized_stale", game_date=str(game_date), records=finalized)

    log.info(
        "live_stats_triggered",
        game_date=str(game_date),
        records_processed=result.records_processed or 0,
        all_games_complete=all_complete,
    )

    # Whether this run left every game of the night final and stored, which its answer's
    # `night` says: the night's post-game work starts on it. Asked only when the check
    # above found no live row (`stored` is None while one is open, and a run
    # cannot close a game and settle it at once: a game settles minutes after its
    # final is stored), so the polls while games are on read nothing more. Not
    # when the check could not be read either: the next answer has it.
    now_stored = None
    if stored is not None:
        try:
            now_stored = await run_in_db_thread(stored_final_night, game_date, slate)
        except Exception as e:
            log.warning("live_stats_stored_final_check_failed", error=str(e))
        if now_stored is not None and now_stored.complete:
            log.info("live_stats_slate_final", game_date=str(game_date), games=len(now_stored.seen))

    # The night as this run and the finalize steps above left it, for the live
    # wire: gofer hands it on, and the wire streams what changed to the
    # open screens (services/live_sheet.py). The answer is the push, so no one
    # watches the tables. A sheet that can't be read, or doesn't hold together as
    # one (a row that fails validation), leaves the run's answer as it was: the
    # screens' own reads still find the rows.
    try:
        sheet = LiveSheet.model_validate(await run_in_db_thread(live_sheet, game_date, slate))
    except Exception as e:
        log.warning("live_sheet_failed", game_date=str(game_date), error=str(e))
        sheet = None

    # Whose plays gofer is to ask for next, beside this beat (POST /v1/internal/live-plays).
    try:
        due = await run_in_db_thread(plays_due, sheet.games) if sheet else []
    except Exception as e:
        log.warning("plays_due_failed", game_date=str(game_date), error=str(e))
        due = []

    return LiveStatsResponse(
        status=result.status,
        message=result.message,
        data=LiveStatsData(
            pipeline_name="live_game_stats",
            status=result.status,
            records_processed=result.records_processed or 0,
            games_total=games_count,
            all_games_complete=all_complete,
            duration_seconds=result.duration_seconds,
            sheet=sheet,
            plays_due=due or None,
            night=await _night_state(game_date, final=now_stored is not None and now_stored.complete),
        ),
    )


async def _night_state(night: date, final: bool) -> Optional[NightState]:
    """Where the night stands, for the durable flow that runs it; None when it can't be read (the next answer
    has it)."""
    try:
        return await run_in_db_thread(night_state, night, final)
    except Exception as e:
        log.warning("night_state_failed", game_date=str(night), error=str(e)[:300])
        return None


async def _run_all(job_id: str, date_override: Optional[date], pipeline_names: list[str]) -> None:
    """Every pipeline, then the engine is told, also when some failed: one may have written part."""
    outcomes = await _run_pipelines_background(job_id, date_override=date_override, pipeline_names=pipeline_names)
    if any(outcome["status"] != ApiStatus.SKIPPED for outcome in outcomes.values()):
        await poke_engine("every pipeline was run")


@router.post("/all", response_model=JobCreatedResponse)
async def trigger_all_pipelines(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD) for all pipelines. Omit for automatic date."),
) -> JobCreatedResponse:
    """
    Trigger all non-SCHEDULED pipelines in the background (fire-and-forget).

    Returns immediately with a job ID. Use GET /jobs/{job_id} to check status.
    Intended for backfills and manual use.

    Pass ?date=YYYY-MM-DD to backfill all pipelines for a specific date.
    """
    pipeline_names = [
        name for name, cls in PIPELINE_REGISTRY.items()
        if cls.config.category != PipelineCategory.SCHEDULED
    ]

    job_manager = get_job_manager()
    job = await job_manager.create_job(len(pipeline_names))
    asyncio.create_task(_run_all(job.job_id, date, pipeline_names))  # noqa: TID251 runs asked for by hand. A deploy cuts them

    log.info(
        "pipeline_job_started",
        job_id=job.job_id,
        pipeline_count=len(pipeline_names),
        date_override=str(date) if date else None,
    )

    return JobCreatedResponse(
        status=ApiStatus.SUCCESS,
        message=f"Pipeline job started. Use GET /jobs/{job.job_id} to check status.",
        data=PipelineJobInfo(
            job_id=job.job_id,
            status=job.status,
            created_at=job.created_at,
            pipelines_total=job.pipelines_total,
        ),
    )


@router.post("/all/sync", response_model=AllPipelinesResponse)
async def trigger_all_pipelines_sync(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD) for all pipelines. Omit for automatic date."),
) -> AllPipelinesResponse:
    """
    Trigger all non-SCHEDULED pipelines synchronously (blocks until complete).

    WARNING: This can take several minutes. Use POST /all for fire-and-forget.
    Only use this endpoint if you need the results immediately and can wait.

    Pass ?date=YYYY-MM-DD to backfill all pipelines for a specific date.
    """
    async with engine_told("every pipeline was run") as ran:
        results = await run_all_pipelines(date_override=date)
        ran += results.values()

    # Determine overall status
    all_success = all(r.status == ApiStatus.SUCCESS for r in results.values())
    overall_status = ApiStatus.SUCCESS if all_success else ApiStatus.ERROR
    message = (
        "All pipelines completed successfully"
        if all_success
        else "Some pipelines failed"
    )

    return AllPipelinesResponse(
        status=overall_status,
        message=message,
        data=results,
    )


@router.get("/jobs", response_model=JobListResponse)
async def list_jobs(
    _: str = Security(verify_pipeline_token),
    limit: int = Query(default=10, ge=1, le=50, description="Max jobs to return"),
) -> JobListResponse:
    """
    List recent pipeline jobs.

    Returns most recent jobs first.
    """
    job_manager = get_job_manager()
    jobs = await job_manager.list_jobs(limit=limit)

    return JobListResponse(
        status=ApiStatus.SUCCESS,
        message=f"Found {len(jobs)} jobs",
        data=[
            PipelineJobInfo(
                job_id=j.job_id,
                status=j.status,
                created_at=j.created_at,
                started_at=j.started_at,
                completed_at=j.completed_at,
                duration_seconds=j.duration_seconds,
                pipelines_total=j.pipelines_total,
                pipelines_completed=j.pipelines_completed,
                pipelines_failed=j.pipelines_failed,
                current_pipeline=j.current_pipeline,
            )
            for j in jobs
        ],
    )


@router.get("/jobs/{job_id}", response_model=JobStatusResponse)
async def get_job_status(
    job_id: str,
    _: str = Security(verify_pipeline_token),
) -> JobStatusResponse:
    """
    Get the status of a pipeline job.

    Returns current status, progress, and results for completed pipelines.
    """
    job_manager = get_job_manager()
    job = await job_manager.get_job(job_id)

    if job is None:
        raise HTTPException(
            status_code=404,
            detail=f"Job {job_id} not found. Jobs are kept in memory and may be lost on restart.",
        )

    # Convert internal results to API results
    results = {
        name: PipelineJobResult(
            pipeline_name=r.pipeline_name,
            status=r.status,
            message=r.message,
            started_at=r.started_at,
            completed_at=r.completed_at,
            duration_seconds=r.duration_seconds,
            records_processed=r.records_processed,
            error=r.error,
        )
        for name, r in job.results.items()
    }

    return JobStatusResponse(
        status=ApiStatus.SUCCESS,
        message=f"Job is {job.status.value}",
        data=PipelineJobDetail(
            job_id=job.job_id,
            status=job.status,
            created_at=job.created_at,
            started_at=job.started_at,
            completed_at=job.completed_at,
            duration_seconds=job.duration_seconds,
            pipelines_total=job.pipelines_total,
            pipelines_completed=job.pipelines_completed,
            pipelines_failed=job.pipelines_failed,
            current_pipeline=job.current_pipeline,
            results=results,
            error=job.error,
        ),
    )


def _check_unmet_dependencies(
    pipeline_cls,
    succeeded_in_batch: set[str],
    date_override: Optional[date] = None,
    since: Optional[datetime] = None,
) -> list[str]:
    """
    Check if a pipeline's depends_on requirements are met.

    A dependency is met if it either succeeded earlier in this batch OR has a
    successful PipelineRun since `since` (UTC naive). Without `since` the
    cutoff is midnight UTC of the NBA date.

    Tonight's post-game batch has to pass `since`. Its runs start after midnight
    UTC (the evening in the US), so last night's runs sit on the right side of
    tonight's midnight cutoff: on any day after a game day, every dependency
    was "met" by the previous night's success. That is how season totals came
    to be written ahead of the night's game log on 38 nights of 2025-26, and
    why their own readiness check had no game rows to check against.

    Returns:
        List of unmet dependency names (empty if all met).
    """
    deps = pipeline_cls.config.depends_on
    if not deps:
        return []

    from cv_core.db.models.pipeline_run import PipelineRun as PRModel

    target_date = date_override or nba_date_et()

    unmet = []
    for dep_name in deps:
        if dep_name in succeeded_in_batch:
            continue
        if not PRModel.was_successful_on_date(dep_name, target_date, after=since):
            unmet.append(dep_name)

    return unmet


async def _run_pipelines_background(
    job_id: str,
    date_override: Optional[date] = None,
    pipeline_names: Optional[list[str]] = None,
    nba_date: Optional[date] = None,
    batch_id=None,
    dependencies_since: Optional[datetime] = None,
    after=None,
) -> dict[str, dict]:
    """
    Run pipelines in the background and update job status.

    This function is spawned as a background task and runs independently.
    pipeline_names: subset of PIPELINE_REGISTRY to run; defaults to all non-SCHEDULED.
    nba_date: the batch's game date, shared by every pipeline in it.
    batch_id: `nba.pipeline_batches` row to fold the outcomes back into, so the
        durable record says what happened rather than only what was intended.
    dependencies_since: a dependency that is not in this batch counts as met
        only if it succeeded at or after this moment (UTC naive). See
        `_check_unmet_dependencies`.
    after: awaited last, with the names that succeeded in this batch.

    Returns each pipeline's outcome by name.
    """
    job_manager = get_job_manager()
    outcomes: dict[str, dict] = {}

    if pipeline_names is None:
        pipeline_names = [
            name for name, cls in PIPELINE_REGISTRY.items()
            if cls.config.category != PipelineCategory.SCHEDULED
        ]

    log.info(
        "background_job_starting",
        job_id=job_id,
        pipelines=pipeline_names,
        date_override=str(date_override) if date_override else None,
    )

    await job_manager.update_job_started(job_id)

    # Track which pipelines succeeded in this batch for dependency checks.
    succeeded_in_batch: set[str] = set()

    try:
        for i, name in enumerate(pipeline_names, 1):
            # Dependency enforcement: skip if depends_on pipelines haven't succeeded.
            pipeline_cls = PIPELINE_REGISTRY[name]
            # A background task shares the event loop with every route, so its
            # run-table reads go to a worker thread like the gates' do.
            unmet_deps = await run_in_db_thread(
                _check_unmet_dependencies,
                pipeline_cls,
                succeeded_in_batch,
                date_override,
                dependencies_since,
            )

            if unmet_deps:
                log.warning(
                    "pipeline_dependency_not_met",
                    job_id=job_id,
                    pipeline=name,
                    unmet_dependencies=unmet_deps,
                )
                job_result = JobResultInternal(
                    pipeline_name=name,
                    status=ApiStatus.SKIPPED,
                    message=f"Skipped: dependencies not met ({', '.join(unmet_deps)})",
                )
                await job_manager.add_pipeline_result(job_id, name, job_result)
                outcomes[name] = {
                    "status": "skipped",
                    "reason": f"unmet_dependencies:{','.join(unmet_deps)}",
                }
                continue

            log.info(
                "background_pipeline_starting",
                job_id=job_id,
                pipeline=name,
                step=f"{i}/{len(pipeline_names)}",
            )

            await job_manager.update_current_pipeline(job_id, name)

            try:
                result = await run_pipeline(name, date_override=date_override, nba_date=nba_date)

                job_result = JobResultInternal(
                    pipeline_name=name,
                    status=result.status,
                    message=result.message,
                    started_at=result.started_at,
                    completed_at=result.completed_at,
                    duration_seconds=result.duration_seconds,
                    records_processed=result.records_processed,
                    error=result.error,
                )

                await job_manager.add_pipeline_result(job_id, name, job_result)
                outcomes[name] = {
                    "status": result.status,
                    "records": result.records_processed,
                    "partial": result.partial,
                }

                if result.status == ApiStatus.SUCCESS:
                    succeeded_in_batch.add(name)

                log.info(
                    "background_pipeline_completed",
                    job_id=job_id,
                    pipeline=name,
                    status=result.status,
                )

            except Exception as e:
                log.error(
                    "background_pipeline_error",
                    job_id=job_id,
                    pipeline=name,
                    error=str(e),
                )

                job_result = JobResultInternal(
                    pipeline_name=name,
                    status="error",
                    message=f"Pipeline failed with exception: {e}",
                    error=str(e),
                )
                await job_manager.add_pipeline_result(job_id, name, job_result)
                outcomes[name] = {"status": "error", "error": str(e)[:200]}

        # Check if all succeeded
        job = await job_manager.get_job(job_id)
        all_success = job.pipelines_failed == 0 if job else False

        await job_manager.complete_job(job_id, success=all_success)

        log.info(
            "background_job_completed",
            job_id=job_id,
            success=all_success,
            completed=job.pipelines_completed if job else 0,
            failed=job.pipelines_failed if job else 0,
        )

    except Exception as e:
        log.error("background_job_failed", job_id=job_id, error=str(e))
        await job_manager.complete_job(job_id, success=False, error=str(e))
    finally:
        # Outside the try so a job that died halfway still leaves a durable
        # record of how far it got.
        if batch_id is not None:
            try:
                await run_in_db_thread(PipelineBatch.close, batch_id, outcomes)
            except Exception as e:
                # No connection for the record (close itself never raises): what
                # the batch wrote is still passed on.
                log.error("pipeline_batch_close_failed", batch_id=str(batch_id), error=str(e)[:300])
        if after is not None:
            await after(succeeded_in_batch)
    return outcomes


# ── Deployment ────────────────────────────────────────────────────────────────

@router.post("/deploy")
async def trigger_deploy(
    source: Optional[str] = Query(None, description="'manual' when triggered from dashboard"),
    service: Optional[str] = Query(None, description="'backend' or 'data_platform'; omit to deploy both"),
    _: str = Security(verify_pipeline_token),
) -> dict:
    """
    Trigger nightly production deploys via GitHub repository_dispatch.

    Sends a `nightly-deploy` event to both the backend and data-platform GitHub repos,
    which fires their deploy workflows (railway up + smoke tests). Called by gofer
    daily at 2AM CST and available for manual dashboard triggers.

    When source=manual the endpoint self-records to cron_job_runs so the result
    appears in the scheduler timeline and deployments section immediately. Gofer
    triggered runs are recorded by gofer's reporter instead.

    Any dispatch failing answers **502** `{status: "error", data: outcomes}`.

    Requires:
        GITHUB_DEPLOY_TOKEN  — GitHub PAT with repo + workflow scopes
        BACKEND_GITHUB_REPO  — e.g. "username/backend"
        DATA_PLATFORM_GITHUB_REPO — e.g. "username/data-platform"
    """
    import json as _json
    from core.settings import settings

    token = settings.github_deploy_token.get_secret_value() if settings.github_deploy_token else None
    all_repos = {
        "backend": settings.backend_github_repo,
        "data_platform": settings.data_platform_github_repo,
    }
    repos = {service: all_repos[service]} if service and service in all_repos else all_repos

    missing: list[str] = []
    if not token:
        missing.append("GITHUB_DEPLOY_TOKEN")
    missing += [k for k, v in repos.items() if not v]
    if missing:
        raise HTTPException(
            status_code=503,
            detail=f"GitHub deploy config not set: {missing}",
        )

    log.info("github_dispatch_firing", repos=list(repos.values()), source=source)
    triggered_at = datetime.now(timezone.utc)

    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }

    async def dispatch(repo: str) -> httpx.Response:
        url = f"https://api.github.com/repos/{repo}/dispatches"
        return await client.post(url, json={"event_type": "nightly-deploy"}, headers=headers)

    async with httpx.AsyncClient(timeout=30) as client:
        results = await asyncio.gather(
            *[dispatch(repo) for repo in repos.values()],
            return_exceptions=True,
        )

    completed_at = datetime.now(timezone.utc)
    duration_ms = int((completed_at - triggered_at).total_seconds() * 1000)

    outcomes: dict = {}
    all_ok = True
    for name, result in zip(repos.keys(), results):
        if isinstance(result, Exception):
            outcomes[name] = {"ok": False, "error": str(result)}
            all_ok = False
        else:
            # GitHub returns 204 No Content on success
            ok = result.status_code in (204, 200)
            outcomes[name] = {"ok": ok, "status": result.status_code}
            if not ok:
                outcomes[name]["body"] = result.text[:200]
                all_ok = False

    deploy_status = "success" if all_ok else "error"
    failed_repos = {
        name: outcome.get("error") or f"HTTP {outcome.get('status')}: {outcome.get('body', '')}".strip()
        for name, outcome in outcomes.items()
        if not outcome.get("ok")
    }
    if all_ok:
        log.info("github_dispatch_fired", status=deploy_status, outcomes=outcomes)
    else:
        log.error("github_dispatch_failed", status=deploy_status, outcomes=outcomes, source=source)

    # Self-record when triggered manually from the dashboard so the run
    # appears in the timeline and deployment cards without waiting for gofer.
    if source == "manual":
        snippet = _json.dumps(outcomes)[:300]
        error_msg = None if all_ok else _json.dumps(failed_repos)

        def _record() -> None:
            from db.models.nba.cron_job_run import CronJobRun
            CronJobRun.create(
                job_name="deploy",
                triggered_at=triggered_at,
                completed_at=completed_at,
                duration_ms=duration_ms,
                result="success" if all_ok else "failure",
                http_status=None,
                attempts=1,
                error_message=error_msg,
                response_snippet=snippet,
            )

        await run_in_db_thread(_record)

    if not all_ok:
        return JSONResponse(
            status_code=502,
            content={
                "status": deploy_status,
                "message": f"Deploy dispatch failed for: {', '.join(failed_repos)}",
                "data": outcomes,
                "error_code": DEPLOY_DISPATCH_FAILED_CODE,
            },
        )

    return {"status": deploy_status, "message": f"Deploy dispatched to GitHub ({deploy_status})", "data": outcomes}


# ── Playoffs ──────────────────────────────────────────────────────────────────

# Holds the background runs /playoffs starts, so none is garbage-collected mid-run.
_POSTSEASON_RUNS: set[asyncio.Task] = set()


def _start_in_background(coro) -> None:
    """Run a coroutine after the response, keeping a reference until it ends."""
    task = asyncio.create_task(coro)  # noqa: TID251 runs asked for by hand. A deploy cuts them
    _POSTSEASON_RUNS.add(task)
    task.add_done_callback(_POSTSEASON_RUNS.discard)


@router.post("/playoffs", response_model=PipelineResponse)
async def trigger_playoffs(
    _: str = Security(verify_pipeline_token),
) -> PipelineResponse:
    """
    Trigger the playoff bracket pipeline, then the postseason box scores.

    Fetches current NBA playoff series standings from NBA Stats API (SeriesStandings)
    and upserts to nba.playoff_series. Then starts game_history with no options:
    this season's play-in and playoff games and box scores, reloaded whole (it
    idles outside the postseason). It runs in the background, because two
    whole-postseason calls take a while; its run has its own row in
    nba.pipeline_runs and alerts on failure like any run. The response is the
    bracket's.

    Each postseason morning the calendar runs the two by itself
    (services/calendar_flow.py).
    """
    result = await run_pipeline("playoff_bracket")
    _start_in_background(_run_and_tell("game_history", "the postseason's box scores were stored"))
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/game-history", response_model=PipelineResponse)
async def trigger_game_history(
    _: str = Security(verify_pipeline_token),
    seasons: list[str] = Query(
        default=[],
        description="Seasons to load, e.g. `seasons=2012-13&seasons=2013-14`. Omit for this season's postseason "
                    "(a no-op outside it).",
    ),
    season_types: list[str] = Query(
        default=[],
        description="Any of `regular`, `play_in`, `playoffs`. Omit for all three (with `seasons`).",
    ),
) -> PipelineResponse:
    """
    Trigger the game-history pipeline.

    Writes whole seasons of games and box scores into nba.games and
    nba.player_game_stats, one PlayerGameLogs call per season and season type.
    The history load passes the seasons wanted; a re-run updates rows in place.
    """
    for season in seasons:
        if not _SEASON_RE.match(season) or int(season[5:]) != (int(season[:4]) + 1) % 100:
            raise HTTPException(status_code=422, detail=f"season must look like 2025-26, got {season!r}")
        if int(season[:4]) < GAME_HISTORY_FIRST_YEAR:
            # Older seasons use abbreviations nba.teams has no alias for (SEA, NJN, ...),
            # so their games would be dropped, not loaded.
            raise HTTPException(status_code=422, detail=f"game history starts at 2012-13, got {season!r}")
    unknown = [t for t in season_types if t not in SEASON_TYPE_PARAMS]
    if unknown:
        raise HTTPException(status_code=422, detail=f"unknown season types {unknown}; use {list(SEASON_TYPE_PARAMS)}")
    if season_types and not seasons:
        raise HTTPException(status_code=422, detail="season_types needs seasons")
    options = {"seasons": seasons, "season_types": season_types} if seasons else None
    result = await run_pipeline("game_history", options=options)
    await _tell_engine("box scores were loaded", result)
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/preseason-market", response_model=PipelineResponse)
async def trigger_preseason_market(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override snapshot date (YYYY-MM-DD). Omit for automatic date."),
    league_id: Optional[int] = Query(None, description="Override the ESPN league to pull from (must be rolled to the target season)."),
) -> PipelineResponse:
    """
    Trigger the preseason-market pipeline, and what goes with it.

    Player-profiles first: a new signing needs his nba.players row before the
    snapshot can attach ESPN's rank and line to him. Then the snapshot: ESPN
    draft ranks, auction values, and real-draft crowd averages (ADP, average
    auction price) into nba.draft_market, plus projected stat lines into
    nba.player_projections once ESPN publishes them. Then cv-projection, which
    is built on the day's ESPN line. Each runs whatever the one before it did.
    The last two no-op outside the Aug 15 – Oct 31 window and while the league
    has not rolled to the target season.

    Each day of the window the calendar runs the last two by itself, after
    player-profiles' own time (services/calendar_flow.py). The response is the
    market run's.
    """
    options = {"league_id": league_id} if league_id is not None else None
    async with engine_told("the projection was built") as ran:
        profiles = await run_pipeline("player_profiles")
        result = await run_pipeline("preseason_market", date_override=date, options=options)
        projection = await run_pipeline("cv_projection", date_override=date)
        ran += [profiles, result, projection]
    log.info(
        "preseason_chain_complete",
        player_profiles=profiles.status, preseason_market=result.status, cv_projection=projection.status,
    )
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/season-history", response_model=PipelineResponse)
async def trigger_season_history(
    _: str = Security(verify_pipeline_token),
    seasons: list[str] = Query(
        default=[],
        description="Seasons to write, e.g. `seasons=2023-24&seasons=2024-25`. Omit for the season just finished.",
    ),
) -> PipelineResponse:
    """
    Trigger the season-history pipeline.

    Writes one row per player per completed regular season into
    nba.player_history — the Court Vision projection's input. Manual: the
    one-time backfill passes every season wanted; the yearly append passes
    nothing, after the regular season ends.
    """
    for season in seasons:
        if not _SEASON_RE.match(season):
            raise HTTPException(status_code=422, detail=f"season must look like 2025-26, got {season!r}")
    result = await run_pipeline("season_history", options={"seasons": seasons} if seasons else None)
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/nfl-week", response_model=PipelineResponse)
async def trigger_nfl_week(_: str = Security(verify_pipeline_token)) -> PipelineResponse:
    """
    Trigger the nfl-week pipeline.

    Football's players, how each is today, the schedule, and ESPN's projections of this week and the ones ahead, into
    schema nfl. A few seconds, and rows that say nothing new are left alone.
    """
    result = await run_pipeline("nfl_week")
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/nfl-stats", response_model=PipelineResponse)
async def trigger_nfl_stats(
    _: str = Security(verify_pipeline_token),
    seasons: list[int] = Query(
        default=[],
        description="Seasons to load, by the year they start in, e.g. `seasons=2024&seasons=2025`. Omit for the one that is on.",
    ),
) -> PipelineResponse:
    """
    Trigger the nfl-stats pipeline.

    What happened in every week of a football season, and what was known before each, from nflverse's nightly files into
    schema nfl. With seasons named, ESPN's projections of them are read too: the backfill, some ten seconds a season.
    """
    for season in seasons:
        if season < FOOTBALL_FROM:
            raise HTTPException(status_code=422, detail=f"football's seasons are read from {FOOTBALL_FROM} on, got {season}")
    result = await run_pipeline("nfl_stats", options={"seasons": seasons} if seasons else None)
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/injury-report-history", response_model=PipelineResponse)
async def trigger_injury_report_history(
    _: str = Security(verify_pipeline_token),
    seasons: list[str] = Query(
        default=[],
        description="Seasons to load, e.g. `seasons=2023-24&seasons=2024-25`. Omit for every season since 2019-20.",
    ),
    force: bool = Query(False, description="Read the days that are stored already again"),
) -> PipelineResponse:
    """
    Trigger the injury-report-history pipeline.

    Stores the NBA's 5:30 PM ET injury report of every day a season's teams
    played, and of the day before, in nba.injury_reports and
    nba.injury_report_lines: what a replay of the pricing model reads to know
    who was listed as what. Manual: once for the history (some ten minutes
    for every season; a run that stopped is finished by the next), then once
    after each season. Days stored already are not read again.
    """
    for season in seasons:
        if not _SEASON_RE.match(season):
            raise HTTPException(status_code=422, detail=f"season must look like 2025-26, got {season!r}")
    result = await run_pipeline("injury_report_history", options={"seasons": seasons, "force": force})
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/cv-projection", response_model=PipelineResponse)
async def trigger_cv_projection(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override snapshot date (YYYY-MM-DD). Omit for automatic date."),
    force: bool = Query(False, description="Run outside the Aug 15 - Oct 31 preseason window."),
) -> PipelineResponse:
    """
    Trigger the cv-projection pipeline.

    Builds Court Vision's projection — three seasons of history, ESPN's line,
    the curated adjustments — into nba.player_projections with source 'cv'.
    It has no time of its own: it runs after the preseason-market snapshot,
    and the projections editor runs it after an adjustment is saved.
    """
    result = await run_pipeline("cv_projection", date_override=date, options={"force": True} if force else None)
    await _tell_engine("the projection was built", result)
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/live-projection", response_model=PipelineResponse)
async def trigger_live_projection(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(
        False,
        description="Rebuild today's projection even when it is stored (the dashboard's Run button).",
    ),
) -> PipelineResponse:
    """
    Trigger the live-projection pipeline: every player's line for each game his
    team has left, as of this morning, into nba.player_projections under source
    `cv_live`.

    It has no time of its own: it runs first every morning of the season, so
    the day's boards are built on it. This route is the same run on demand. The day's projection is kept once stored
    and the run waits for last night's box scores; `force` skips both and
    replaces today's rows.
    """
    result = await run_pipeline("live_projection", options={"force": True} if force else None)
    await _tell_engine("the live projection was built", result)
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/daily-rankings", response_model=PipelineResponse)
async def trigger_daily_rankings(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(
        False,
        description="Rebuild today's projection and boards even when they are stored (the dashboard's Run button).",
    ),
) -> PipelineResponse:
    """
    Trigger the morning's rankings: the live-projection pipeline (every
    player's line for each game left), then the daily-rankings pipeline: Court
    Vision's two standard boards (points and 9-cat, from the backend, which
    reads that projection) and ESPN's ranks that morning, into
    nba.daily_rankings.

    A morning runs them by itself, from 03:15 ET (services/morning_flow.py);
    this route is the same run on demand. Gates on the calendar and on the
    day (no run row): outside the regular season there is nothing to store, and
    once today's boards and ESPN's ranks are both in there is nothing to do. A
    call before last night's box scores have landed fails as waiting.

    The boards wait for the projection through the early morning: a run whose
    projection was not built (it is waiting, or it failed) stores no boards,
    and answers with the projection's result. From 10 AM ET they are stored on
    what there is: the backend reads the newest projection it has and, with
    none in the last days, the blend it used before, and the board's `model`
    says which.

    A projection run that was skipped because another one holds its lock (a
    note saved in the editor, the morning's own run) is still building today's
    projection, so no boards are built, forced or not: they would read
    yesterday's projection and, kept for the day, never see today's.

    `force` skips both gates and those waits, and replaces today's rows.
    Between midnight and 3 AM ET the backend's day is still yesterday, and a
    run then, forced or not, stores nothing: yesterday morning's projection
    and boards are never replaced by ones that have seen last night's games.

    Once the boards are stored, the model-score pipeline is started in the
    background: how the stored lines did on the nights since. Then what those
    nights call for, a refit of the model or a refit's trial, on the mornings
    they call for one (services/model_tuning.py). Nothing waits for either, and
    the next morning's run makes up for one that failed.
    """
    if not force:
        reason = await _daily_rankings_idle()
        if reason:
            return PipelineResponse(status=ApiStatus.SKIPPED, message=reason)
    options = {"force": True} if force else None
    projection = await run_pipeline("live_projection", options=options)
    if projection.status == ApiStatus.SKIPPED:
        log.info("daily_rankings_projection_in_progress", live_projection=projection.message)
        return PipelineResponse(
            status=ApiStatus.SKIPPED,
            message=f"Today's projection is being built by another run; the boards wait for it ({projection.message})",
            data=projection,
        )
    if projection.status == ApiStatus.ERROR and not force and daily_rankings_now().hour < DAILY_RANKINGS_WAIT_UNTIL_HOUR_ET:
        log.info("daily_rankings_wait_for_projection", live_projection=projection.message)
        await _tell_engine("the live projection was built", projection)     # it may have stored part before it failed
        return PipelineResponse(status=projection.status, message=projection.message, data=projection)
    result = await run_pipeline("daily_rankings", options=options)
    log.info("daily_rankings_chain_complete", live_projection=projection.status, daily_rankings=result.status)
    await _tell_engine("the live projection was built", projection)
    if result.status == ApiStatus.SUCCESS:
        _start_in_background(_score_and_tune())
    return PipelineResponse(status=result.status, message=result.message, data=result)


async def _score_and_tune() -> None:
    """How the lines did on the nights since, then the refit or the trial that those nights call for."""
    morning = fantasy_day_start(fantasy_day())
    await run_pipeline("model_score")
    if (name := await run_in_db_thread(model_tuning.next_run, morning)) is not None:
        await _tune(name, options=model_tuning.UNASKED)


async def _tune(name: str, options: Optional[dict] = None) -> PipelineResult:
    """Run one of the model's two, and poke the engine when it put other numbers in force."""
    since = datetime.now(timezone.utc)
    result = await run_pipeline(name, options=options)
    if await run_in_db_thread(model_tuning.went_live, since):
        await poke_engine("a refit of the model went live")
    return result


@router.post("/model-score", response_model=PipelineResponse)
async def trigger_model_score(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Score every night of the season again, not only the ones with no score."),
) -> PipelineResponse:
    """
    Trigger the model-score pipeline: how far off the live projection's lines
    and chances to play were on every night since that has no score yet, and
    on the last few nights again, into nba.model_scores.

    It has no time of its own: it runs once the day's boards are stored. This
    route is the same run on demand.
    """
    result = await run_pipeline("model_score", options={"force": True} if force else None)
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/model-refit", response_model=PipelineResponse)
async def trigger_model_refit(_: str = Security(verify_pipeline_token)) -> PipelineResponse:
    """
    Trigger the model-refit pipeline: the pricing model's numbers fitted again
    on every season stored, into nba.model_versions with how they did on
    seasons they had not seen.

    Two or three minutes. The daily-rankings trigger starts one when four weeks
    of new nights are in, or two with a miss that lasts; this route is the same
    run on demand. It changes no price: one that passes is tried on the nights
    that follow (`/model-trial`), and priced from once it held, or once it is
    adopted by hand (`POST /v1/dashboard/model/versions/{id}/adopt`).
    """
    result = await run_pipeline("model_refit")
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/model-trial", response_model=PipelineResponse)
async def trigger_model_trial(_: str = Security(verify_pipeline_token)) -> PipelineResponse:
    """
    Trigger the model-trial pipeline: the newest refit that passed, beside the
    numbers in force on the nights since it was made. After a week of nights it
    is adopted and the engine prices from it, or it did harm and never is.

    The daily-rankings trigger starts it on each morning with a night to try;
    this route is the same run on demand. With no refit on trial, or no night
    since, it stores nothing.
    """
    result = await _tune("model_trial")
    return PipelineResponse(status=result.status, message=result.message, data=result)


def _daily_rankings_idle_reason(today: date) -> Optional[str]:
    try:
        phase = get_season_phase(today)
    except (FileNotFoundError, ValueError):
        phase = "regular"   # no calendar on this box: the backend's answer decides
    if phase != "regular":
        return "Outside the regular season: no rankings to store"
    if daily_rankings_stored_on(today).complete:
        return "Today's rankings are already stored"
    return None


async def _daily_rankings_idle() -> Optional[str]:
    """Why a daily-rankings call has nothing to do, or None when it should run."""
    return await run_in_db_thread(_daily_rankings_idle_reason, daily_rankings_today())


@router.post("/analyst", response_model=PipelineResponse)
async def trigger_analyst(
    _: str = Security(verify_pipeline_token),
    wait: bool = Query(
        False,
        description="Answer with the run's result instead of starting it in the background (it takes minutes).",
    ),
) -> PipelineResponse:
    """
    Trigger the analyst's morning run (the Live rankings plan, steps 4 and 5).

    A fixed screen picks the players whose stored news might say something a
    box score cannot; each gets one read from the backend's analyst, whose
    proposal is checked here (it must cite a stored item and stay inside its
    bounds) before it becomes a note in nba.projection_adjustments' `analyst`
    scope. Every read is logged in nba.analyst_reads. Then the morning's
    projection is built again with those notes applied and the backend's two
    boards are built on it. Live (`ANALYST_LIVE`, the default), they replace
    the day's own (`cv_live`, `cv`), and the same morning without the notes is
    kept beside them (`cv_live_shadow`, boards `cv_plain`). In shadow they are
    the pair kept beside (`cv_live_shadow`, boards `cv_shadow`) and nothing a
    user sees reads any of it.

    A morning runs it by itself, once the day's boards are stored
    (services/morning_flow.py). This route is the same run on demand, and is
    never a second bill: a player whose facts are the ones
    his last completed read saw is not read again. The run takes minutes, so
    the route answers at once unless `wait` is set; the reads show in the
    projections editor's digest as they finish.
    """
    if wait:
        result = await _run_and_tell("analyst", "the analyst's notes were stored")
        return PipelineResponse(status=result.status, message=result.message, data=result)
    _start_in_background(_run_and_tell("analyst", "the analyst's notes were stored"))
    return PipelineResponse(status=ApiStatus.SUCCESS, message="The analyst's morning run was started")
