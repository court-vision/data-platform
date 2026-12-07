"""
Pipeline API Routes

Endpoints for triggering data pipelines. Uses token-based authentication
(not Clerk) to allow cron jobs and scheduled tasks to trigger pipelines.

The /all endpoint uses a fire-and-forget pattern:
- Returns immediately with a job ID
- Pipelines run in the background
- Use /jobs/{job_id} to check status
"""

import asyncio
import re
from datetime import date, datetime, timedelta, timezone
from typing import Literal, NamedTuple, Optional

import httpx
import pytz
from fastapi import APIRouter, Security, HTTPException, Query
from fastapi.responses import JSONResponse

from core.job_manager import (
    get_job_manager,
    PipelineJobResult as JobResultInternal,
)
from core.logging import get_logger
from core.nba_calendar import nba_date_et
from core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from db.models.nba.pipeline_batch import (
    ALL_SKIPPED,
    DISPATCHED,
    WINDOW_CLOSED,
    PipelineBatch,
)
from pipelines import (
    run_pipeline,
    run_all_pipelines,
    list_pipelines,
    PIPELINE_REGISTRY,
    get_pipelines_by_category,
)
from pipelines.analyst import due_reason as analyst_due_reason
from pipelines.availability import Due as AvailabilityDue, due_now as availability_due_now
from pipelines.config import PipelineCategory
from pipelines.daily_rankings import (
    WAIT_UNTIL_HOUR_ET as DAILY_RANKINGS_WAIT_UNTIL_HOUR_ET,
    now_eastern as daily_rankings_now,
    stored_on as daily_rankings_stored_on,
    today_et as daily_rankings_today,
)
from pipelines.game_logs import GAME_HISTORY_FIRST_YEAR, SEASON_TYPE_PARAMS
from pipelines.gates import (
    GateDecision,
    espn_batch_gate,
    post_game_close_floor,
    post_game_window,
    pre_game_window,
)
from pipelines.news_claims import idle_reason as news_claims_idle_reason
from schemas.pipeline import (
    PipelineResponse,
    AllPipelinesResponse,
    JobCreatedResponse,
    JobStatusResponse,
    JobListResponse,
    PipelineJobInfo,
    PipelineJobDetail,
    PipelineJobResult,
    LiveStatsResponse,
    LiveStatsData,
)
from schemas.common import ApiStatus
from services.alert_service import AlertEvent, get_alert_service
from services.schedule_service import get_season_phase

# The gate routes here (pre-game, post-game, live-stats) are `async def`, so
# they run on the private process's one event loop, which they share with
# /health, the scheduled-pickups, dime-checkins, dime-asks and availability ticks and cron-run ingestion. Every blocking
# call in them goes to a worker thread: run_in_db_thread for Peewee,
# asyncio.to_thread for the NBA scoreboard, whose sync tenacity retry sleeps
# 2-30 s between attempts. Run inline, the live-stats gate stalled the loop
# 0.3-8 s per call on game nights: about 21 false /health 503s and slow pickup
# ticks in the week to 2026-10-13. tests/api/test_gate_routes_off_loop.py fails
# a blocking call made on the loop.
router = APIRouter(prefix="/pipelines", tags=["pipelines"])
log = get_logger("pipeline_api")

DEPLOY_DISPATCH_FAILED_CODE = "DEPLOY_DISPATCH_FAILED"
DEPLOY_ALERT_DEDUPE = timedelta(hours=12)
# Keyed per NBA date, so this is belt-and-braces over the durable
# `PipelineBatch.swept` latch — long enough that a restart mid-sweep cannot
# produce a second message for the same night.
POST_GAME_INCOMPLETE_DEDUPE = timedelta(hours=12)
_SEASON_RE = re.compile(r"^\d{4}-\d{2}$")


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

    Direct trigger: the ESPN batch gate lives in the post-game endpoint, which
    is what production calls. A `?watch=true` loop mode used to duplicate that
    gate here for a cron-runner job that was never registered; it referenced an
    `ApiStatus` member that does not exist, so it would have raised on its first
    real request. Removed rather than fixed — one gate is the point.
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


_ESPN_ENDPOINT = (
    "https://lm-api-reads.fantasy.espn.com/apis/v3/games/fba/seasons/{}/segments/0/leagues/{}"
)


def _is_current_espn_season(league_info: dict) -> bool:
    """An ESPN team in this season's league (`settings.espn_year`).

    Saved teams from earlier seasons stay in `usr.teams`. Their leagues are
    over: ESPN answers with the last day of that season (day 175 in the
    2026-11-17 logs) and a matchup period no current snapshot is in, so they
    say nothing about tonight's batch. Lineup snapshots skip them the same way
    (`season_mismatch`).
    """
    from core.settings import settings

    if league_info.get("provider", "espn") != "espn":
        return False
    try:
        return int(league_info.get("year") or settings.espn_year) == settings.espn_year
    except (TypeError, ValueError):
        return False


def _first_espn_league():
    """(team, league_info) for the first ESPN team in this season, or (None, None).

    A single league is enough for both the gate and the watermark probe:
    `latestScoringPeriod` is ESPN's league-level day index, and every NBA league
    shares the same calendar. It has to be this season's league, though: the
    first team found used to be an earlier season's, so the gate compared day 175
    against this season's snapshots, never waited for ESPN, and spent its retry
    budget in the evening.
    """
    import json
    from db.models.teams import Team
    from services import credential_service

    for team in Team.select():
        try:
            stored = json.loads(team.league_info)
            if not _is_current_espn_season(stored):
                continue
            return team, credential_service.hydrate(team, stored)
        except Exception:
            continue
    return None, None


def _fetch_espn_league(league_info, views):
    """One GET against a league. Returns the parsed payload, or None on any failure."""
    import requests
    from core.settings import settings

    endpoint = _ESPN_ENDPOINT.format(
        league_info.get("year", settings.espn_year), league_info.get("league_id")
    )
    resp = requests.get(
        endpoint,
        params={"view": views},
        cookies={
            "espn_s2": league_info.get("espn_s2", ""),
            "SWID": league_info.get("swid", ""),
        },
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()


def _espn_team_ids() -> list[int]:
    """Team ids of every saved ESPN team in this season's leagues.

    The gate compares ESPN's day index against what we stored **for each of
    them**: one team's newest row is not evidence about another's, and reading
    it as if it were is why a partial run could never retry the teams it
    missed. `league_info` is read unhydrated — the provider tag is not a secret
    and decrypting five credential blobs to read it would be silly. A team from
    an earlier season is scored against its own finished league, so its rows
    say nothing about tonight's batch and can hold the gate open every poll.
    """
    import json
    from db.models.teams import Team

    ids = []
    for team in Team.select():
        try:
            if _is_current_espn_season(json.loads(team.league_info)):
                ids.append(team.team_id)
        except Exception:
            continue
    return ids


def _espn_baselines(team_ids: list[int], matchup_period) -> dict[int, Optional[int]]:
    """team_id -> newest stored watermark in `matchup_period` (None if no row yet).

    Scoped to ESPN's *current* matchup period, so the first day of a new period
    reads as "not seeded" rather than inheriting the last period's watermark —
    which is how a period's day-0 row goes missing (PENDING_PROD_CHECKS #3).
    Falls back to the team's highest watermark overall when ESPN did not report
    a current period; that still answers "has ESPN moved past us", just without
    the seeding signal.
    """
    from peewee import fn
    from db.models.stats.daily_matchup_score import DailyMatchupScore

    baselines: dict[int, Optional[int]] = {team_id: None for team_id in team_ids}
    if not team_ids:
        return baselines

    query = (
        DailyMatchupScore
        .select(
            DailyMatchupScore.team_id,
            fn.MAX(DailyMatchupScore.scoring_period_id).alias("watermark"),
        )
        .where(DailyMatchupScore.team_id.in_(team_ids))
        .group_by(DailyMatchupScore.team_id)
    )
    if matchup_period is not None:
        query = query.where(DailyMatchupScore.matchup_period == matchup_period)

    for row in query.dicts():
        baselines[row["team_id"]] = row["watermark"]
    return baselines


class EspnObservation(NamedTuple):
    """One look at ESPN's league status, shared by the probe and the gate."""

    latest_scoring_period: Optional[int]
    current_matchup_period: Optional[int]


def probe_espn_watermark() -> Optional[EspnObservation]:
    """Record one observation of ESPN's day watermark beside its materialized totals.

    Answers the one assumption the live-score watermark design rests on: that ESPN
    advances `status.latestScoringPeriod` at or *after* the moment matchup
    `totalPoints` absorbs the previous day. If it advances first, a snapshot taken
    in between records a watermark that overstates what its score covers, and the
    read path drops a day.

    The measurement is Δ = t(totalPoints changes) − t(latestScoringPeriod changes),
    taken across a night of these log lines. **Δ ≤ 0 means the assumption holds**
    and `live_window_from_watermark` is safe to enable. See
    docs/PENDING_PROD_CHECKS.md #4.

    `latestScoringPeriod` is undefined or 0 before opening night, so this produces
    nothing useful until 2026-10-20 — which is why it has to be deployed first.

    Instrumentation only: never raises, never affects whether a pipeline runs.
    Returns the observation so the gate can reuse this request instead of
    making a second one.
    """
    try:
        _, league_info = _first_espn_league()
        if not league_info:
            return None

        payload = _fetch_espn_league(league_info, ["mSettings", "mMatchup"])
        status = payload.get("status", {}) or {}
        latest_scoring_period = status.get("latestScoringPeriod")
        current_matchup_period = status.get("currentMatchupPeriod")

        # totalPoints for the current matchup period. Both sides are logged: they
        # move together in ESPN's batch, so either changing marks the same instant.
        home_total = away_total = None
        for matchup in payload.get("schedule") or []:
            if matchup.get("matchupPeriodId") == current_matchup_period:
                home_total = (matchup.get("home") or {}).get("totalPoints")
                away_total = (matchup.get("away") or {}).get("totalPoints")
                break

        log.info(
            "espn_watermark_probe",
            latest_scoring_period=latest_scoring_period,
            current_matchup_period=current_matchup_period,
            home_total_points=home_total,
            away_total_points=away_total,
        )
        return EspnObservation(latest_scoring_period, current_matchup_period)
    except Exception as exc:
        log.warning("espn_watermark_probe_failed", error=type(exc).__name__)
        return None


def _espn_scoring_period_advanced(
    nba_date: date,
    observed: Optional[EspnObservation] = None,
    succeeded_tonight: bool = False,
    attempts_tonight: int = 0,
) -> GateDecision:
    """Should an ESPN-gated pipeline run on this poll?

    The I/O half of `gates.espn_batch_gate`: reads ESPN's league status (reusing
    `probe_espn_watermark`'s response when this poll already made one) and the
    stored watermarks, then hands both to the pure decision.

    Args:
        nba_date: the game date this batch covers — the 02:30 CST fallback is
            anchored to the morning after it, not to a bare hour-of-day.
        observed: `latestScoringPeriod` / `currentMatchupPeriod` already fetched
            this poll; passing it avoids a second identical request.
        succeeded_tonight: the pipeline already completed since the window opened.
        attempts_tonight: runs started since the window opened (the retry budget).
    """
    from core.settings import settings

    now_cst = datetime.now(pytz.timezone("US/Central"))
    espn_team, espn_league_info = _first_espn_league()

    if not espn_team or not espn_league_info:
        return espn_batch_gate(
            now_cst=now_cst,
            nba_date=nba_date,
            league_present=False,
            espn_period=None,
            baselines={},
            succeeded_tonight=succeeded_tonight,
            attempts_tonight=attempts_tonight,
            max_attempts=settings.espn_gate_max_attempts,
        )

    if observed is None:
        try:
            payload = _fetch_espn_league(espn_league_info, "mSettings")
            status = payload.get("status", {}) or {}
            observed = EspnObservation(
                status.get("latestScoringPeriod"), status.get("currentMatchupPeriod")
            )
        except Exception as e:
            log.warning("espn_peek_failed", error=str(e))
            observed = EspnObservation(None, None)

    baselines = _espn_baselines(_espn_team_ids(), observed.current_matchup_period)

    return espn_batch_gate(
        now_cst=now_cst,
        nba_date=nba_date,
        league_present=True,
        espn_period=observed.latest_scoring_period,
        baselines=baselines,
        succeeded_tonight=succeeded_tonight,
        attempts_tonight=attempts_tonight,
        max_attempts=settings.espn_gate_max_attempts,
    )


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
    post-game and live gates. Fired weekly by the cron-runner "schedule-sync"
    job with ?source=cdn.
    """
    result = await run_pipeline(
        "game_start_times",
        date_override=date,
        options={"source": source, "include_preseason": include_preseason},
    )
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/espn-injury-status", response_model=PipelineResponse)
async def trigger_espn_injury_status(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override report date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the ESPN injury status pipeline.

    Fetches player injury/availability status from ESPN Fantasy API and upserts
    to nba.player_injuries. Free alternative to the BALLDONTLIE injury endpoint.
    Pass ?date=YYYY-MM-DD to backfill a specific date.
    """
    result = await run_pipeline("espn_injury_status", date_override=date)
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/breakout-detection", response_model=PipelineResponse)
async def trigger_breakout_detection(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override detection date (YYYY-MM-DD). Omit for automatic date."),
) -> PipelineResponse:
    """
    Trigger the breakout streamer detection pipeline.

    Analyzes current injuries to prominent starters and identifies teammates
    most likely to absorb their minutes. Results written to nba.breakout_candidates.

    Depends on espn_injury_status and player_season_stats being fresh.
    Pass ?date=YYYY-MM-DD to run detection as of a specific date.
    """
    result = await run_pipeline("breakout_detection", date_override=date)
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
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


@router.post("/pre-game", response_model=PipelineResponse)
async def trigger_pre_game(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Bypass window and dedup gates. Use for manual triggers or backfills."),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Implies force=true."),
) -> PipelineResponse:
    """
    Pre-game pipeline trigger with per-pipeline self-gating.

    Called every 15 minutes by the cron-runner. For each PRE_GAME pipeline:
    1. Window gate: skips if current time is before (first_game - window_minutes)
    2. Dedup gate: skips if the pipeline already ran successfully today
    3. Concurrency gate: skips if the pipeline is already running

    Each pipeline has its own window override (pre_game_window_minutes); otherwise
    the global settings.pre_game_window_minutes default applies.

    Safe to call frequently — gates return immediately with no-ops.
    Pass ?force=true to skip all gates.
    Pass ?date=YYYY-MM-DD to target a specific date (implies force=true).
    """
    from core.settings import settings
    from db.models.nba.games import Game
    from db.models.pipeline_run import PipelineRun

    force = force or (date is not None)

    eastern = pytz.timezone("US/Eastern")
    now_et = datetime.now(eastern)
    now_et_naive = now_et.replace(tzinfo=None)
    nba_date = nba_date_et(now_et)

    target_date = date or nba_date

    # Off the event loop, every read: see the note above `router`.
    if not force:
        # Exit early if no games today — nothing to prep for
        games_today = await run_in_db_thread(Game.get_games_on_date, nba_date)
        if not games_today:
            log.info("pre_game_no_games", nba_date=str(nba_date))
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message=f"No games scheduled for NBA date {nba_date}",
            )

    first_game_time = (
        await run_in_db_thread(Game.get_earliest_game_time_on_date, nba_date)
        if not force
        else None
    )

    pre_game_pipelines = get_pipelines_by_category(PipelineCategory.PRE_GAME)
    pipelines_to_run = []
    decisions: dict[str, dict] = {}

    for cls in pre_game_pipelines:
        name = cls.config.name

        if not force:
            # Window gate: skip if too early for this pipeline
            if first_game_time:
                window_minutes = cls.config.pre_game_window_minutes or settings.pre_game_window_minutes
                window = pre_game_window(
                    now_et_naive, first_game_time, nba_date, window_minutes
                )
                if not window.open:
                    log.info(
                        "pre_game_window_not_open",
                        pipeline=name,
                        window_minutes=window_minutes,
                        opens_at=str(window.opens_at),
                        current_time=str(now_et_naive),
                    )
                    decisions[name] = {"decision": "skip", "reason": "window_not_open"}
                    continue

            # Dedup gate: skip if already ran successfully today.
            # Pipelines with skip_batch_dedup manage their own internal dedup
            # and must not be blocked by an early "success with 0 records" run.
            if not cls.config.skip_batch_dedup:
                if await run_in_db_thread(PipelineRun.was_successful_on_date, name, nba_date):
                    log.info("pre_game_already_ran", pipeline=name, nba_date=str(nba_date))
                    decisions[name] = {"decision": "skip", "reason": "already_ran"}
                    continue

            # Concurrency gate: skip if already running
            if await run_in_db_thread(PipelineRun.is_running, name):
                log.info("pre_game_already_running", pipeline=name)
                decisions[name] = {"decision": "skip", "reason": "already_running"}
                continue

            decisions[name] = {"decision": "run", "reason": "due"}
        else:
            decisions[name] = {"decision": "run", "reason": "forced"}

        pipelines_to_run.append(name)

    if not pipelines_to_run:
        # Not recorded as a batch, unlike post-game's equivalent. The pre-game
        # window has no upper bound, so it stays open from ~150 min before tip
        # until the NBA date rolls at 06:00 ET — "not open yet" or "already ran"
        # is the answer on nearly all of the day's 52 polls. `nba.cron_job_runs`
        # already holds a row per trigger with the response body.
        return PipelineResponse(
            status=ApiStatus.SUCCESS,
            message=f"All pre-game pipelines skipped (window not open or already ran) for {nba_date}",
        )

    job_manager = get_job_manager()
    job = await job_manager.create_job(len(pipelines_to_run))
    batch = await _record_batch(
        "pre_game",
        target_date,
        DISPATCHED,
        "dispatched",
        decisions,
        job_id=job.job_id,
        forced=force,
    )
    asyncio.create_task(
        _run_pipelines_background(
            job.job_id,
            date_override=target_date if date else None,
            pipeline_names=pipelines_to_run,
            nba_date=target_date,
            batch_id=batch,
        )
    )

    log.info(
        "pre_game_triggered",
        nba_date=str(target_date),
        job_id=job.job_id,
        pipeline_count=len(pipelines_to_run),
        pipelines=pipelines_to_run,
        forced=force,
    )

    return PipelineResponse(
        status=ApiStatus.SUCCESS,
        message=f"Pre-game pipelines triggered for {target_date}. Job ID: {job.job_id}",
    )


@router.post("/post-game", response_model=PipelineResponse)
async def trigger_post_game(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Bypass all gates and dedup check. Use for backfills."),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Implies force=true."),
) -> PipelineResponse:
    """
    Post-game pipeline trigger with per-pipeline self-gating.

    Called every 15 minutes by the cron-runner. Applies two batch-level gates
    (time window and data readiness) then per-pipeline dedup:
    1. Time window: only attempt within [estimated_last_game_end, estimated_last_game_end + window]
    2. Data readiness: all games on the NBA date are Final (live scoreboard check)
    3. Per-pipeline dedup: skip if the pipeline already ran successfully today
    4. Per-pipeline concurrency: skip if the pipeline is already running

    Per-pipeline dedup enables partial batch retries — if one pipeline fails, the
    next cron invocation will retry only the failed pipeline, not the whole batch.
    A pipeline skipped for an unmet dependency has no successful run either, so
    it is retried on the same terms, and a dependency counts as met only by a
    success since the window opened.

    Once the window has **closed**, one last poll sweeps the night: any pipeline
    with no successful run for the date is recorded and alerted
    (`post_game_incomplete`). That is the check that turns a silent skip into a
    message — a night where every poll decided "nothing to do" otherwise leaves
    no trace outside the logs.

    Pass ?force=true to skip all gates (useful for manual re-triggers or backfills).
    The dependency rule is not a gate: a forced run of tonight's batch still
    skips a pipeline whose dependency has not succeeded since the window opened.
    Pass ?date=YYYY-MM-DD to backfill a specific date (implies force=true).
    """
    from core.settings import settings
    from db.models.nba.games import Game
    from db.models.pipeline_run import PipelineRun
    from pipelines.extractors.nba_api import NBAApiExtractor

    # A date override implies force — skip all time/readiness gating
    force = force or (date is not None)
    observed: Optional[EspnObservation] = None

    eastern = pytz.timezone("US/Eastern")
    now_et = datetime.now(eastern)
    nba_date = nba_date_et(now_et)

    # Cutoff for "tonight": runs at or after the window opened. Assigned where
    # the window is known: just below for a forced run of tonight's batch,
    # inside the gated path otherwise. A `?date=` backfill has none.
    window_open_utc: Optional[datetime] = None

    if force and date is None:
        # A forced run of tonight's batch skips the gates, not the dependency
        # rule. The night it is reached for is a night things are being held:
        # on the date cutoff, a game log that fails in this batch leaves its
        # dependents running on last night's success, and that run then dedups
        # them for the rest of the night. A day without games has no window.
        latest_game_time = await run_in_db_thread(Game.get_latest_game_time_on_date, nba_date)
        if latest_game_time:
            opens_at = post_game_window(
                now_et.replace(tzinfo=None),
                latest_game_time,
                nba_date,
                settings.estimated_game_duration_minutes,
                settings.post_game_pipeline_window_minutes,
            ).opens_at
            window_open_utc = (
                eastern.localize(opens_at).astimezone(pytz.utc).replace(tzinfo=None)
            )

    if not force:
        # Check if there are any scheduled games on the NBA date
        latest_game_time = await run_in_db_thread(Game.get_latest_game_time_on_date, nba_date)
        if not latest_game_time:
            log.info("post_game_no_games", nba_date=str(nba_date))
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message=f"No games scheduled for NBA date {nba_date}",
            )

        # One watermark observation per poll, taken before any gate can return
        # early — the ESPN flip happens partway through this window and the
        # whole point is to bracket it across the full 20:00–07:59 CST span the
        # cron polls, not just the post-game window. Only on nights that have
        # games, so it costs nothing in the offseason. The gate below is handed
        # the result rather than making a second request.
        # See docs/PENDING_PROD_CHECKS.md #4. A DB read plus an ESPN GET with a
        # 10 s timeout, so it runs in a worker thread with its own connection.
        observed = await run_in_db_thread(probe_espn_watermark)

        now_et_naive = now_et.replace(tzinfo=None)
        window = post_game_window(
            now_et_naive,
            latest_game_time,
            nba_date,
            settings.estimated_game_duration_minutes,
            settings.post_game_pipeline_window_minutes,
            # However early the last tip, the window outlasts ESPN's nightly
            # batch, so the ESPN-gated snapshot still gets its polls.
            closes_no_earlier_than=post_game_close_floor(nba_date),
        )
        window_open_utc = (
            eastern.localize(window.opens_at).astimezone(pytz.utc).replace(tzinfo=None)
        )

        if window.closed:
            return await _sweep_closed_post_game_window(nba_date, window_open_utc)

        if not window.open:
            log.info(
                "post_game_outside_window",
                nba_date=str(nba_date),
                estimated_end=str(window.opens_at),
                window_end=str(window.closes_at),
                current_time=str(now_et_naive),
            )
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message="Outside post-game window",
            )

        # Gate 2: Data readiness — verify all games are actually Final via live scoreboard
        nba_extractor = NBAApiExtractor()
        try:
            all_final = await asyncio.to_thread(nba_extractor.check_all_games_final, nba_date)
        except Exception as e:
            log.error("post_game_scoreboard_error", nba_date=str(nba_date), error=str(e))
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message="Live scoreboard check failed, will retry",
            )

        if not all_final:
            log.info(
                "post_game_games_not_final",
                nba_date=str(nba_date),
            )
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message="Games still in progress, will retry next interval",
            )

    # Per-pipeline dedup: determine which pipelines still need to run
    post_game_pipelines = get_pipelines_by_category(PipelineCategory.POST_GAME)
    pipelines_to_run = []
    time_gated_pipelines = []
    decisions: dict[str, dict] = {}

    for cls in post_game_pipelines:
        name = cls.config.name

        if not force:
            if await run_in_db_thread(PipelineRun.is_running, name):
                log.info("post_game_pipeline_concurrency_skip", pipeline=name)
                decisions[name] = {"decision": "skip", "reason": "already_running"}
                continue

            # Time gate: skip until the pipeline's earliest_run_time_cst is reached.
            # Tracked separately so the response can distinguish "deferred" from "done".
            if cls.config.earliest_run_time_cst is not None:
                central = pytz.timezone("US/Central")
                now_cst = datetime.now(central)
                if now_cst.time() < cls.config.earliest_run_time_cst:
                    log.info(
                        "post_game_pipeline_time_gated",
                        pipeline=name,
                        earliest_cst=str(cls.config.earliest_run_time_cst),
                        current_cst=now_cst.strftime("%H:%M"),
                    )
                    time_gated_pipelines.append(name)
                    decisions[name] = {"decision": "skip", "reason": "time_gated"}
                    continue

            already_ran = await run_in_db_thread(
                PipelineRun.was_successful_on_date, name, nba_date, after=window_open_utc
            )

            if cls.config.espn_gated:
                # The ESPN gate subsumes dedup for these pipelines: "every team's
                # stored watermark already covers ESPN's current period" is a
                # stronger statement than "a run succeeded", because a run that
                # succeeded before ESPN's batch landed wrote stale totals. It is
                # handed the success and attempt counts so it can stop retrying
                # rather than re-running every poll for the rest of the window.
                # The attempt count is read in its own thread hop: as an
                # argument to the call below it ran on the event loop.
                attempts = (
                    await run_in_db_thread(PipelineRun.count_since, name, window_open_utc)
                    if window_open_utc
                    else 0
                )
                gate = await run_in_db_thread(
                    _espn_scoring_period_advanced,
                    nba_date,
                    observed,
                    already_ran,
                    attempts,
                )
                if not gate.run:
                    log.info(
                        "post_game_espn_gate_not_ready",
                        pipeline=name,
                        reason=gate.reason,
                        **gate.detail,
                    )
                    decisions[name] = {"decision": "skip", "reason": gate.reason}
                    continue
                log.info(
                    "post_game_espn_gate_open",
                    pipeline=name,
                    reason=gate.reason,
                    **gate.detail,
                )
                decisions[name] = {"decision": "run", "reason": gate.reason}
            else:
                if already_ran:
                    log.info("post_game_pipeline_dedup_skip", pipeline=name, nba_date=str(nba_date))
                    decisions[name] = {"decision": "skip", "reason": "already_ran"}
                    continue
                decisions[name] = {"decision": "run", "reason": "due"}
        else:
            decisions[name] = {"decision": "run", "reason": "forced"}

        pipelines_to_run.append(name)

    if not pipelines_to_run:
        if time_gated_pipelines:
            log.info(
                "post_game_pipelines_time_gated",
                nba_date=str(nba_date),
                time_gated=time_gated_pipelines,
            )
            await _record_batch(
                "post_game", nba_date, ALL_SKIPPED, "time_gated", decisions, forced=force
            )
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message=f"Post-game pipelines deferred for {nba_date}: {time_gated_pipelines} waiting for earliest_run_time_cst, will retry",
            )
        log.info("post_game_all_complete", nba_date=str(nba_date))
        await _record_batch(
            "post_game", nba_date, ALL_SKIPPED, "already_complete", decisions, forced=force
        )
        return PipelineResponse(
            status=ApiStatus.SUCCESS,
            message=f"All post-game pipelines already completed for {nba_date}",
        )

    target_date = date or nba_date
    job_manager = get_job_manager()
    job = await job_manager.create_job(len(pipelines_to_run))
    batch = await _record_batch(
        "post_game",
        target_date,
        DISPATCHED,
        "dispatched",
        decisions,
        job_id=job.job_id,
        forced=force,
    )
    asyncio.create_task(
        _run_pipelines_background(
            job.job_id,
            date_override=target_date if date else None,
            pipeline_names=pipelines_to_run,
            nba_date=target_date,
            batch_id=batch,
            # The same cutoff the dedup above uses for "tonight". None for a
            # `?date=` backfill, which keeps the date-based rule.
            dependencies_since=window_open_utc,
        )
    )

    log.info(
        "post_game_triggered",
        nba_date=str(target_date),
        job_id=job.job_id,
        pipeline_count=len(pipelines_to_run),
        pipelines=pipelines_to_run,
        forced=force,
    )

    return PipelineResponse(
        status=ApiStatus.SUCCESS,
        message=f"Post-game pipelines triggered for {target_date}. Job ID: {job.job_id}",
    )


async def _sweep_closed_post_game_window(
    nba_date: date, window_open_utc: datetime
) -> PipelineResponse:
    """The night's last word: did every post-game pipeline actually run?

    Runs on the first poll after the window closes and never again for that
    date — `PipelineBatch.swept` is the latch, durable so it survives the
    redeploy that happens at 03:00 CST every night. Anything that never
    succeeded is written into the batch row and alerted once.

    This is the check that was missing when `daily_matchup_scores` went five
    days without running (PENDING_PROD_CHECKS #3): every individual poll
    correctly decided there was nothing to do, and nothing ever asked whether
    the night as a whole had come up empty.
    """
    from db.models.pipeline_run import PipelineRun

    def _survey() -> Optional[dict[str, dict]]:
        if PipelineBatch.swept("post_game", nba_date):
            return None
        return {
            cls.config.name: {
                "status": (
                    "success"
                    if PipelineRun.was_successful_on_date(
                        cls.config.name, nba_date, after=window_open_utc
                    )
                    else "never_ran"
                )
            }
            for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)
        }

    survey = await run_in_db_thread(_survey)
    if survey is None:
        return PipelineResponse(
            status=ApiStatus.SUCCESS,
            message=f"Post-game window closed for {nba_date}; already swept",
        )

    missing = sorted(name for name, row in survey.items() if row["status"] != "success")
    if missing:
        log.error(
            "post_game_incomplete",
            nba_date=str(nba_date),
            missing=missing,
            ran=len(survey) - len(missing),
        )
    else:
        log.info("post_game_window_closed_complete", nba_date=str(nba_date))

    await run_in_db_thread(
        PipelineBatch.open,
        "post_game",
        nba_date,
        WINDOW_CLOSED,
        "incomplete" if missing else "complete",
        survey,
        None,
        False,
        bool(missing),
    )

    if missing:
        await get_alert_service().notify_async(AlertEvent(
            key=f"post_game_incomplete:{nba_date}",
            severity="critical",
            title=f"Post-game pipelines never ran for {nba_date}",
            body=(
                f"The post-game window has closed and {len(missing)} of {len(survey)} "
                f"pipelines have no successful run for this NBA date: {', '.join(missing)}. "
                "That data is not coming back on its own — a manual "
                "`?force=true&date=` trigger is the only way to fill it. "
                "Run it before the next slate tips off: season totals have no "
                "as-of date, so a backfill during the games writes tonight's "
                "under the old date."
            ),
            fields={
                "nba_date": str(nba_date),
                "missing": ", ".join(missing),
                "ran": len(survey) - len(missing),
            },
            dedupe=POST_GAME_INCOMPLETE_DEDUPE,
        ))

    return PipelineResponse(
        status=ApiStatus.SUCCESS,
        message=(
            f"Post-game window closed for {nba_date}; never ran: {', '.join(missing)}"
            if missing
            else f"Post-game window closed for {nba_date}; all pipelines ran"
        ),
    )


async def _record_batch(
    category: str,
    nba_date: date,
    decision: str,
    reason: str,
    decisions: dict[str, dict],
    job_id: Optional[str] = None,
    forced: bool = False,
):
    """Write the batch's decision row and return its id (None if unwritable)."""
    batch = await run_in_db_thread(
        PipelineBatch.open,
        category,
        nba_date,
        decision,
        reason,
        decisions,
        job_id,
        forced,
    )
    return batch.id if batch is not None else None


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


@router.post("/scheduled-pickups", response_model=PipelineResponse)
async def trigger_scheduled_pickups(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Run even when no pickup is due (the dashboard's Run button)."),
) -> PipelineResponse:
    """
    Trigger the scheduled-pickups pipeline — the executor tick for usr.scheduled_pickups.

    Called every minute by the 'scheduled-pickups' cron job. Gates on whether any
    pickup or stream lane decision is due (one query, no run row); when one is,
    asks the backend to make the decisions and attempt the due rows, and emails
    each outcome. The backend owns the retry rules, so a tick that finds nothing
    due costs one query.
    """
    if not force and not await _due_pickups_exist():
        return PipelineResponse(status=ApiStatus.SKIPPED, message="No scheduled pickups are due")
    result = await run_pipeline("scheduled_pickups")
    return PipelineResponse(status=result.status, message=result.message, data=result)


DUE_PICKUPS_SQL = (
    "SELECT EXISTS (SELECT 1 FROM usr.scheduled_pickups WHERE status = 'pending' "
    "AND not_before_at <= now() AND (next_attempt_at IS NULL OR next_attempt_at <= now())) "
    "OR EXISTS (SELECT 1 FROM usr.stream_lanes WHERE status = 'active' AND next_decision_at <= now())"
)


def _has_due_pickups() -> bool:
    from db.base import db
    row = db.execute_sql(DUE_PICKUPS_SQL).fetchone()
    return bool(row and row[0])


async def _due_pickups_exist() -> bool:
    return await run_in_db_thread(_has_due_pickups)


@router.post("/dime-checkins", response_model=PipelineResponse)
async def trigger_dime_checkins(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Run even when no team is switched on (the dashboard's Run button)."),
) -> PipelineResponse:
    """
    Trigger the dime-checkins pipeline: Dime's check-ins, in shadow (the Dime
    autopilot plan, step 3).

    Called every 15 minutes by the 'dime-checkins' cron job. Gates on whether any
    team is switched on (usr.autopilot, one query, no run row); when one is, asks
    the backend to start the check-ins that are due. The backend owns the
    schedule and runs each check-in once per team, kind and day.
    """
    if not force and not await _autopilot_on():
        return PipelineResponse(status=ApiStatus.SKIPPED, message="No team has Dime's check-ins switched on")
    result = await run_pipeline("dime_checkins")
    return PipelineResponse(status=result.status, message=result.message, data=result)


# The table is the backend's (migration 0042); until that has run, nothing is switched on
AUTOPILOT_TABLE_SQL = "SELECT to_regclass('usr.autopilot') IS NOT NULL"
AUTOPILOT_ON_SQL = "SELECT EXISTS (SELECT 1 FROM usr.autopilot WHERE paused_at IS NULL)"


def _has_autopilot_on() -> bool:
    from db.base import db
    table = db.execute_sql(AUTOPILOT_TABLE_SQL).fetchone()
    if not (table and table[0]):
        return False
    row = db.execute_sql(AUTOPILOT_ON_SQL).fetchone()
    return bool(row and row[0])


async def _autopilot_on() -> bool:
    return await run_in_db_thread(_has_autopilot_on)


@router.post("/dime-asks", response_model=PipelineResponse)
async def trigger_dime_asks(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Run even when no ask is due (the dashboard's Run button)."),
) -> PipelineResponse:
    """
    Trigger the dime-asks pipeline: what users asked Dime to do at a time (the
    Dime desk redesign, step 2). Each ask runs once, as a check-in of its own:
    one Dime turn on the check-ins budget.

    Called every minute by the 'dime-asks' cron job, so an ask starts in the
    minute it was saved for. Gates on whether any ask is due, or an ask's
    check-in was left running by a process that died (one query, no run row);
    when one is, asks the backend to start the due asks. The backend owns the
    asks and takes each one once.
    """
    if not force and not await _asks_due():
        return PipelineResponse(status=ApiStatus.SKIPPED, message="No ask is due")
    result = await run_pipeline("dime_asks")
    return PipelineResponse(status=result.status, message=result.message, data=result)


# The table is the backend's (migration 0055); until that has run, nothing is due
ASKS_TABLE_SQL = "SELECT to_regclass('usr.ai_asks') IS NOT NULL"
# A pending ask at or past its time (missed ones too: the backend closes those), or an ask's check-in
# still running past the backend's turn timeout and its margin (6 + 10 minutes): its process died, and
# the backend's sweep frees it. Both read partial indexes (ai_asks_pending_due, ai_checkins_one_running_uq).
DUE_ASKS_SQL = (
    "SELECT EXISTS (SELECT 1 FROM usr.ai_asks WHERE state = 'pending' AND due_at <= now()) "
    "OR EXISTS (SELECT 1 FROM usr.ai_checkins WHERE state = 'running' AND kind = 'ask' "
    "AND started_at < now() - interval '16 minutes')"
)


def _has_due_asks() -> bool:
    from db.base import db
    table = db.execute_sql(ASKS_TABLE_SQL).fetchone()
    if not (table and table[0]):
        return False
    row = db.execute_sql(DUE_ASKS_SQL).fetchone()
    return bool(row and row[0])


async def _asks_due() -> bool:
    return await run_in_db_thread(_has_due_asks)


@router.post("/news", response_model=PipelineResponse)
async def trigger_news(
    _: str = Security(verify_pipeline_token),
) -> PipelineResponse:
    """
    Trigger the news feed pipeline: ESPN's injury notes and per-player news,
    Rotowire and RealGM into nba.news_items, linked to the players and teams
    each item is about; new items about players go to Dime's event check-ins.

    Called every 5 minutes by the 'news' cron job. No gate: each tick reads its
    share of the sources (pipelines/news_feed.py).

    Then starts the news-claims reader in the background when the feed left it
    something to read (`_start_news_claims_if_due`): a decision model's reading
    of each new item, in shadow. The response is the feed's own result.
    """
    result = await run_pipeline("news_feed")
    await _start_news_claims_if_due()
    return PipelineResponse(status=result.status, message=result.message, data=result)


async def _news_claims_idle() -> Optional[str]:
    """Why the news-claims reader has nothing to ask, or None when it should run."""
    return await run_in_db_thread(news_claims_idle_reason)


async def _start_news_claims_if_due() -> bool:
    """Start the news-claims reader in the background when it has something to ask:
    it is switched on with a key, the provider has not just refused the account,
    the month's cap has room and an item is unread.
    Its requests go to an outside API one after another, so the run is not awaited:
    it has its own row in nba.pipeline_runs. Whatever goes wrong deciding that is
    logged and never the news tick's failure: the reader is in shadow, the feed is not."""
    try:
        reason = await _news_claims_idle()
    except Exception as exc:
        log.warning("news_claims_gate_failed", error=f"{type(exc).__name__}: {exc}")
        return False
    if reason:
        log.debug("news_claims_not_started", reason=reason)
        return False
    _start_in_background(run_pipeline("news_claims"))
    return True


@router.post("/news-claims", response_model=PipelineResponse)
async def trigger_news_claims(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Run even when nothing is unread (the dashboard's Run button)."),
) -> PipelineResponse:
    """
    Trigger the news-claims reader, in shadow: a decision model (Jev, through
    OpenRouter) is asked what each new injury, availability or lineup item says
    about each of its players' next game, and the answers are stored in
    nba.news_claims, which no verdict reads (pipelines/news_claims.py).

    No cron job of its own: the news trigger starts it after each feed run that
    leaves an item unread. Each request costs a little, and nothing is asked
    without an OpenRouter key, with the reader switched off, or once the
    month's cap is spent; `force` runs it anyway, and the run then says why it
    asked nothing.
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

    Called every 2 minutes by the 'availability' cron job. Decides from the clock
    and the date's nba.games which sources are due (one query, no run row when
    none is) and polls only those; the rules are `due_sources` in
    pipelines/availability.py.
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
    Trigger the live game stats pipeline.

    Called every ~60 seconds by the cron-runner's live loop. Self-gates
    against the game schedule — returns immediately (no-op) if no games
    are scheduled today or if we're more than 15 minutes before tip-off.

    The all_games_complete field in the response signals the cron-runner
    loop to exit once all games for the day are final.

    Safe to call frequently — runs in milliseconds when outside game window.
    """
    import time
    from datetime import datetime, timedelta

    import pytz

    from db.models.nba.games import Game
    from db.models.nba.live_player_stats import LivePlayerStats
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
                    games_total=0,
                    all_games_complete=True,
                    done=True,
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
                    games_total=games_count,
                    all_games_complete=False,
                    done=False,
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
                        games_total=games_count,
                        all_games_complete=False,
                        done=False,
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
                # The games the message names: the slate and any game a run's
                # scoreboard listed that nba.games does not have.
                games_total=len(stored.seen),
                all_games_complete=True,
                done=True,
                duration_seconds=round(time.monotonic() - start_time, 3),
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

    # Check if all games are final so the cron-runner knows when to exit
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

    return LiveStatsResponse(
        status=result.status,
        message=result.message,
        data=LiveStatsData(
            pipeline_name="live_game_stats",
            status=result.status,
            records_processed=result.records_processed or 0,
            games_total=games_count,
            all_games_complete=all_complete,
            done=all_complete,
            duration_seconds=result.duration_seconds,
        ),
    )


@router.post("/all", response_model=JobCreatedResponse)
async def trigger_all_pipelines(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD) for all pipelines. Omit for automatic date."),
) -> JobCreatedResponse:
    """
    Trigger all non-SCHEDULED pipelines in the background (fire-and-forget).

    Returns immediately with a job ID. Use GET /jobs/{job_id} to check status.
    Intended for backfills and manual use — production runs use the category
    endpoints (/pre-game, /post-game, /live-stats) instead.

    Pass ?date=YYYY-MM-DD to backfill all pipelines for a specific date.
    """
    pipeline_names = [
        name for name, cls in PIPELINE_REGISTRY.items()
        if cls.config.category != PipelineCategory.SCHEDULED
    ]

    job_manager = get_job_manager()
    job = await job_manager.create_job(len(pipeline_names))
    asyncio.create_task(
        _run_pipelines_background(job.job_id, date_override=date, pipeline_names=pipeline_names)
    )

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
    results = await run_all_pipelines(date_override=date)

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

    The post-game batch has to pass `since`. Its runs start after midnight UTC
    (the evening in the US), so last night's runs sit on the right side of
    tonight's midnight cutoff: on any day after a game day, every dependency
    was "met" by the previous night's success. That is how season totals came
    to be written ahead of the night's game log on 38 nights of 2025-26, and
    why their own readiness check had no game rows to check against. The
    pre-game batch wants exactly the loose reading (last night's post-game
    runs are its dependencies) and passes nothing.

    Returns:
        List of unmet dependency names (empty if all met).
    """
    deps = pipeline_cls.config.depends_on
    if not deps:
        return []

    from db.models.pipeline_run import PipelineRun as PRModel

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
) -> None:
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
                result = await run_pipeline(
                    name, date_override=date_override, nba_date=nba_date
                )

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
            await run_in_db_thread(PipelineBatch.close, batch_id, outcomes)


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
    which fires their deploy workflows (railway up + smoke tests). Called by cron-runner
    daily at 2AM CST and available for manual dashboard triggers.

    When source=manual the endpoint self-records to cron_job_runs so the result
    appears in the scheduler timeline and deployments section immediately. Cron-runner
    triggered runs are recorded by the cron-runner reporter instead.

    Any dispatch failing answers **502** `{status: "error", data: outcomes}` (so the
    cron-runner records a failure and its streak alert can fire) and posts a
    `deploy_dispatch_failed` alert to the ops webhook.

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
        await get_alert_service().notify_async(AlertEvent(
            key="deploy_dispatch_failed",
            severity="critical",
            title="Nightly deploy dispatch failed",
            body="\n".join(f"{name} ({repos[name]}): {reason[:300]}" for name, reason in failed_repos.items()),
            fields={
                "source": source or "cron",
                "service": service or "both",
                "failed": ", ".join(failed_repos),
                "ok": ", ".join(name for name, outcome in outcomes.items() if outcome.get("ok")) or None,
            },
            dedupe=DEPLOY_ALERT_DEDUPE,
        ))

    # Self-record when triggered manually from the dashboard so the run
    # appears in the timeline and deployment cards without waiting for cron-runner.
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
    task = asyncio.create_task(coro)
    _POSTSEASON_RUNS.add(task)
    task.add_done_callback(_POSTSEASON_RUNS.discard)


@router.post("/playoffs", response_model=PipelineResponse)
async def trigger_playoffs(
    _: str = Security(verify_pipeline_token),
) -> PipelineResponse:
    """
    Trigger the playoff bracket pipeline, then the postseason box scores.

    Fetches current NBA playoff series standings from NBA Stats API (SeriesStandings)
    and upserts to nba.playoff_series. Called once nightly at ~1 AM ET by the
    'playoffs' cron job in cron-runner.

    Then starts game_history with no options: this season's play-in and
    playoff games and box scores, reloaded whole, or nothing outside the
    postseason. It runs in the background because two whole-postseason calls
    can outlast cron-runner's 30 s request; its run has its own row in
    nba.pipeline_runs and alerts on failure like any run. The response is
    the bracket's.
    """
    result = await run_pipeline("playoff_bracket")
    _start_in_background(run_pipeline("game_history"))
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
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/preseason-market", response_model=PipelineResponse)
async def trigger_preseason_market(
    _: str = Security(verify_pipeline_token),
    date: Optional[date] = Query(None, description="Override snapshot date (YYYY-MM-DD). Omit for automatic date."),
    league_id: Optional[int] = Query(None, description="Override the ESPN league to pull from (must be rolled to the target season)."),
) -> PipelineResponse:
    """
    Trigger the preseason-market pipeline.

    Snapshots ESPN draft ranks, auction values, and real-draft crowd averages
    (ADP, average auction price) into nba.draft_market — plus projected stat
    lines into nba.player_projections once ESPN publishes them. Self-gating:
    no-ops outside the Aug 15 – Oct 31 window and when the league has not
    rolled to the target season. Called daily by the 'preseason-market' cron
    job in cron-runner during draft season.

    The trigger runs three pipelines in order, each whatever the one before
    it did: player-profiles first, so every player's current team is today's
    and a new player (a rookie, a new signing) has his nba.players row before
    the snapshot — the snapshot can only attach ESPN's rank and line to a
    player that row exists for; then preseason-market; then cv-projection,
    which is built on the day's ESPN line and those rosters and gates itself
    on the same window. When player-profiles fails, the other two still run on
    the roster of its last good run. The response is the market run's.
    """
    options = {"league_id": league_id} if league_id is not None else None
    profiles = await run_pipeline("player_profiles")
    result = await run_pipeline("preseason_market", date_override=date, options=options)
    projection = await run_pipeline("cv_projection", date_override=date)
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
    It has no cron job of its own: the preseason-market trigger runs it daily
    as the last link of its chain, and the projections editor runs it after an
    adjustment is saved.
    """
    result = await run_pipeline("cv_projection", date_override=date, options={"force": True} if force else None)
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

    It has no cron job of its own: the daily-rankings trigger runs it first
    every morning of the season, so the day's boards are built on it. This
    route is the same run on demand. The day's projection is kept once stored
    and the run waits for last night's box scores; `force` skips both and
    replaces today's rows.
    """
    result = await run_pipeline("live_projection", options={"force": True} if force else None)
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

    Called hourly through the morning by the 'daily-rankings' cron job. Gates
    on the calendar and on the day (no run row): outside the regular season
    there is nothing to store, and once today's boards and ESPN's ranks are
    both in, the later ticks have nothing to do. A tick before last night's box
    scores have landed, or while the batch that writes them is not done, fails
    as waiting and the next one tries again.

    The boards wait for the projection through the early morning: a tick whose
    projection was not built (it is waiting, or it failed) stores no boards,
    and answers with the projection's result. From 10 AM ET they are stored on
    what there is: the backend reads the newest projection it has and, with
    none in the last days, the blend it used before, and the board's `model`
    says which.

    A projection run that was skipped because another one holds its lock (a
    note saved in the editor, the dashboard's Run button, a request retried
    while the first is still going) is still building today's projection, so
    no boards are built on this tick, forced or not: they would read
    yesterday's projection and, kept for the day, never see today's. The next
    tick builds them.

    `force` skips both gates and those waits, and replaces today's rows.
    Between midnight and 3 AM ET the backend's day is still yesterday, and a
    run then, forced or not, stores nothing: yesterday morning's projection
    and boards are never replaced by ones that have seen last night's games.
    """
    if not force:
        reason = await _daily_rankings_idle()
        if reason:
            await _start_analyst_if_due()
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
        return PipelineResponse(status=projection.status, message=projection.message, data=projection)
    result = await run_pipeline("daily_rankings", options=options)
    analyst = await _start_analyst_if_due()
    log.info("daily_rankings_chain_complete", live_projection=projection.status, daily_rankings=result.status,
             analyst_started=analyst)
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
    """Why a daily-rankings tick has nothing to do, or None when it should run."""
    return await run_in_db_thread(_daily_rankings_idle_reason, daily_rankings_today())


def _analyst_idle_reason(today: date) -> Optional[str]:
    from core.settings import settings

    try:
        phase = get_season_phase(today)
    except (FileNotFoundError, ValueError):
        phase = "regular"   # no calendar on this box: the pipeline's own checks decide
    if phase != "regular":
        return "outside the regular season"
    return analyst_due_reason(settings.nba_season, today)


async def _start_analyst_if_due() -> bool:
    """Start the analyst's morning run in the background when it is due: the day's
    projection and boards are stored and no run of it has succeeded today. Its
    reads take minutes, far longer than cron-runner waits for this tick, so the
    run is not awaited: it has its own row in nba.pipeline_runs, alerts on
    failure like any run, and a failed one is started again by the next tick."""
    reason = await run_in_db_thread(_analyst_idle_reason, daily_rankings_today())
    if reason:
        log.debug("analyst_not_started", reason=reason)
        return False
    _start_in_background(run_pipeline("analyst"))
    return True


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

    It has no cron job of its own: the daily-rankings trigger starts it once
    the day's projection and boards are stored, and again on each later tick
    until a run has succeeded. This route is the same run on demand, and a run
    on demand is never a second bill: a player whose facts are the ones his
    last completed read saw is not read again. The run takes minutes, so the
    route answers at once unless `wait` is set; the reads show in the
    projections editor's digest as they finish.
    """
    if wait:
        result = await run_pipeline("analyst")
        return PipelineResponse(status=result.status, message=result.message, data=result)
    _start_in_background(run_pipeline("analyst"))
    return PipelineResponse(status=ApiStatus.SUCCESS, message="The analyst's morning run was started")
