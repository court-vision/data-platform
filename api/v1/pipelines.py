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
import functools
import re
from datetime import date, datetime, time, timedelta, timezone
from typing import Literal, NamedTuple, Optional

import httpx
import pytz
from fastapi import APIRouter, Body, Security, HTTPException, Query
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
    POST_GAME_FALLBACK_AFTER_OPEN,
    POST_GAME_RETRY,
    GateDecision,
    NightLook,
    NightPipeline,
    earliest_run_at,
    espn_batch_gate,
    espn_fallback_at,
    look_at_night,
    post_game_close_floor,
    post_game_window,
    pre_game_window,
    preseason_market_window,
    tonight_since,
)
from pipelines.news_claims import NEWS_TO_READ, idle_reason as news_claims_idle_reason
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
from schemas.job_events import JobEvents
from schemas.live_stats import LiveSheet, LiveStatsData, LiveStatsResponse
from services import calendar_looks
from services import events as bus
from services import pre_game_schedule
from services.alert_service import AlertEvent, get_alert_service
from services.events import date_keys
from services.game_plays import plays_due
from services.live_sheet import live_sheet
from services.schedule_service import get_season_phase

# The gate routes here (pre-game, post-game, live-stats) are `async def`, so
# they run on the private process's one event loop, which they share with
# /health, the availability tick and cron-run ingestion. Every blocking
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

# The trigger runner's bus (ops.events; services/events.py). gofer starts post-game on the
# first two, the engine's rerun on the third, and the morning's boards on the fourth.
SLATE_FINAL = "slate.final"              # every game of a night final and stored (live stats)
POST_GAME_DUE = "post_game.due"          # a night's next look (this module's post-game looks)
GAME_LOGS_STORED = "game_logs.stored"    # a night's game log and season lines stored, once a night
DAILY_RANKINGS_DUE = "daily_rankings.due"
PRE_GAME_DUE = pre_game_schedule.PRE_GAME_DUE  # a team's next pre-game look (pre_game.due {teams})
SCHEDULE_CHANGED = "schedule.changed"    # nba.games moved (backend migration 0066): every team's times again
# A team due while a by-hand run of its pipeline is still going looks again this much later.
PRE_GAME_BUSY_WAIT = timedelta(minutes=2)
# What the engine and the morning's boards read of a night: its game log and its season lines.
GAME_LOG_PIPELINES = ("player_game_stats", "player_season_stats")
# gofer builds the morning's boards on a clock at this Eastern time, after the backend's day
# turns at 3 AM ET (its daily-rankings job). Keep the two the same.
DAILY_RANKINGS_AT_ET = time(3, 15)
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
    gate here for a gofer job that was never registered; it referenced an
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
    post-game and live gates. Fired weekly by gofer's "schedule-sync"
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
    body: Optional[JobEvents] = Body(None),
) -> PipelineResponse:
    """
    Pre-game: each team's daily actions and lineup alert, at the team's own times.

    gofer calls this on events (the trigger runner's bus), with no clock:

    - `pre_game.due {teams}`: a team's next pre-game time, which this route sets
      after each look at it (services.pre_game_schedule): its daily actions'
      window opening (150 min before the first tip), its lineup alert's (its own
      minutes before), a retry 15 min after a failed run, or the next game day's
      first. The backend sets it due at once when the team's settings change or
      the team is added (migration 0073). One with no teams looks at every team.
    - `schedule.changed {dates}` (a game moved, added or dropped): every team's
      times again.

    A look runs what is due on the teams named, daily actions before the lineup
    alert, and answers once they have run (each team is a backend call or two);
    then it sets each team's next time, or drops it when nothing is switched on.
    A time that cannot be written fails the call (503) so gofer sends the
    events again: a run already settled is not run twice (usr.notification_log).

    Called with no events (by hand), every PRE_GAME pipeline gates itself as on
    the old 15-minute tick: the window from the first tip, the dedup, a running
    pipeline. Pass ?force=true to skip those gates.
    Pass ?date=YYYY-MM-DD to target a specific date (implies force=true).
    """
    from core.settings import settings
    from db.models.nba.games import Game
    from db.models.pipeline_run import PipelineRun

    force = force or (date is not None)
    if not force and body is not None and body.events:
        return await _pre_game_looks(body)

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


def _pre_game_teams(body: JobEvents) -> Optional[set[int]]:
    """The teams the events name, or None for every team (a schedule change, a look at all)."""
    teams: set[int] = set()
    for event in body.events:
        if event.kind == SCHEDULE_CHANGED:
            return None
        if event.kind != PRE_GAME_DUE:
            continue
        named = event.keys.get("teams")
        if not isinstance(named, list):
            return None
        for value in named:
            try:
                teams.add(int(value))
            except (TypeError, ValueError):
                continue
    return teams


async def _pre_game_due(looks: list) -> list[int]:
    """Set (or drop) each look's team's next pre-game time. The teams whose time could not be written."""
    failed = []
    for look in looks:
        keys = {"teams": [look.team_id]}
        if look.next_at is None:
            await run_in_db_thread(bus.cancel_due, PRE_GAME_DUE, keys)
        elif not await run_in_db_thread(bus.emit_due, PRE_GAME_DUE, keys, look.next_at):
            failed.append(look.team_id)
    return failed


def _pre_game_held(look, now: datetime):
    """A team one of whose automations did not start: what is still due now waits a little."""
    if look.run or (look.next_at is not None and look.next_at <= now):
        return pre_game_schedule.TeamLook(look.team_id, next_at=now + PRE_GAME_BUSY_WAIT, day=look.day)
    return look


async def _pre_game_looks(body: JobEvents) -> PipelineResponse:
    """Look at the teams named: run what is due on each, then set when each is next due."""
    from db.models.pipeline_run import PipelineRun

    named = _pre_game_teams(body)
    if named is not None and not named:
        return PipelineResponse(status=ApiStatus.SUCCESS, message="No pre-game teams named")

    now = datetime.now(pytz.utc)
    looks = await run_in_db_thread(pre_game_schedule.look, named, now)
    due = [look for look in looks if look.run]
    idle = [look for look in looks if not look.run]

    if named is None and due:
        # A look at every team only sets times: the ones due now are sent back a few at a
        # time (gofer's batch), each call then runs its own.
        idle += [pre_game_schedule.TeamLook(look.team_id, next_at=now, day=look.day) for look in due]
        due = []

    names = [name for name in pre_game_schedule.AUTOMATIONS if any(name in look.run for look in due)]
    if due:
        busy = [name for name in names if await run_in_db_thread(PipelineRun.is_running, name)]
        if busy:
            # A by-hand run of the same pipeline is going: these teams look again shortly
            log.info("pre_game_busy", pipelines=busy, teams=[look.team_id for look in due])
            wait = now + PRE_GAME_BUSY_WAIT
            idle += [pre_game_schedule.TeamLook(look.team_id, next_at=wait, day=look.day) for look in due]
            due, names = [], []

    failed = await _pre_game_due(idle)
    for look in idle:
        log.info(
            "pre_game_team_next",
            team_id=look.team_id,
            next_look=look.next_at.isoformat() if look.next_at else None,
            game_day=str(look.day) if look.day else None,
        )

    ran: dict[int, tuple[str, ...]] = {}
    if due:
        ran = {look.team_id: look.run for look in due}
        day = due[0].day
        decisions = {
            name: {"decision": "run", "reason": "due",
                   "teams": sorted(t for t, kinds in ran.items() if name in kinds)}
            for name in names
        }
        job = await get_job_manager().create_job(len(names))
        batch = await _record_batch("pre_game", day, DISPATCHED, "dispatched", decisions, job_id=job.job_id)
        log.info("pre_game_triggered", nba_date=str(day), job_id=job.job_id, pipelines=names,
                 teams=sorted(ran), forced=False)
        outcomes = await _run_pipelines_background(
            job.job_id,
            pipeline_names=names,
            nba_date=day,
            batch_id=batch,
            options={name: {"team_ids": decisions[name]["teams"]} for name in names},
        ) or {}
        # A pipeline answered `skipped` never started (another run held its lock), and
        # one with no outcome never got its turn: neither counts as tried, so neither
        # takes the 15-minute retry after a failure. Its teams look again shortly.
        started = {name for name in names
                   if (outcomes.get(name) or {}).get("status") not in (None, ApiStatus.SKIPPED)}
        if started != set(names):
            log.info("pre_game_not_started", pipelines=sorted(set(names) - started), teams=sorted(ran))
        tried = {team: tuple(kind for kind in kinds if kind in started) for team, kinds in ran.items()}
        held = {team for team, kinds in ran.items() if len(tried[team]) < len(kinds)}
        later = datetime.now(pytz.utc)
        after = await run_in_db_thread(pre_game_schedule.look, sorted(ran), later, tried)
        after = [_pre_game_held(look, later) if look.team_id in held else look for look in after]
        failed += await _pre_game_due(after)
        for look in after:
            log.info(
                "pre_game_team_next",
                team_id=look.team_id,
                next_look=look.next_at.isoformat() if look.next_at else None,
                game_day=str(look.day) if look.day else None,
                ran=list(tried.get(look.team_id, ())),
            )

    if failed:
        raise HTTPException(
            status_code=503,
            detail=f"Next pre-game times could not be set for teams {sorted(set(failed))}; ask again",
        )
    ahead = sum(1 for look in idle if look.next_at is not None)
    if ran:
        message = f"Ran {', '.join(names)} on {len(ran)} team(s); next times set"
    else:
        message = f"Nothing due now; next times set for {ahead} team(s)"
    return PipelineResponse(status=ApiStatus.SUCCESS, message=message)


@router.post("/post-game", response_model=PipelineResponse)
async def trigger_post_game(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Bypass all gates and dedup check. Use for backfills."),
    date: Optional[date] = Query(None, description="Override game date (YYYY-MM-DD). Implies force=true."),
    body: Optional[JobEvents] = Body(None),
) -> PipelineResponse:
    """
    Post-game pipelines for a night, started by what happens rather than a poll.

    gofer calls this on two kinds of event (the trigger runner's bus):

    - `slate.final {dates}`: live stats has every game of the night final and
      its box score stored (`/live-stats` records it once a night).
    - `post_game.due {dates}`: the night is due another look, at a time this
      route set itself: a time gate opens (02:00 CST for the ESPN snapshot),
      a failed run's retry comes round (15 minutes), ESPN's batch is waited
      for, the window closes. The night before's look also sets one for the
      next game night, an hour after its window's estimated opening, in case
      live stats never says final.

    Each look decides per pipeline (gates.look_at_night): run now, wait until a
    time, or settled. A pipeline runs once the ones it depends on have run
    tonight (or run before it in the same batch), so dependents start on their
    dependency's success. The look sets the night's next due time
    (ops.emit_due replaces the one before), and so does the end of every batch
    it dispatches, so nothing asks again in between. A call with no event (by
    hand) looks at tonight.

    The first look that finds every pipeline run closes the night: its
    durable row (`window_closed`, reason `complete`) and nothing due after.
    A night still unfinished when the window closes is swept as before: any
    pipeline with no successful run is recorded and alerted
    (`post_game_incomplete`). The night the batch that stored the game log and
    season lines ends, `game_logs.stored {dates}` is recorded once, which is
    what reprices the engine and (after the 03:15 ET day turn) builds the
    morning's boards.

    Pass ?force=true to skip all gates (manual re-triggers or backfills). The
    dependency rule is not a gate: a forced run of tonight's batch still skips
    a pipeline whose dependency has not succeeded since the night's last tip.
    Pass ?date=YYYY-MM-DD to backfill a specific date (implies force=true).
    """
    force = force or (date is not None)
    if force:
        return await _force_post_game(date)

    nights = body.dates((SLATE_FINAL, POST_GAME_DUE)) if body else []
    final = set(body.dates((SLATE_FINAL,))) if body else set()
    if not nights:
        nights = [nba_date_et(datetime.now(pytz.timezone("US/Eastern")))]

    answers = [await _look_at_post_game(night, night in final) for night in nights]
    if len(answers) == 1:
        return answers[0]
    return PipelineResponse(
        status=ApiStatus.SUCCESS,
        message=" | ".join(f"{night}: {answer.message}" for night, answer in zip(nights, answers)),
    )


async def _force_post_game(backfill: Optional[date]) -> PipelineResponse:
    """`?force=true` (tonight) or `?date=` (a backfill): every post-game pipeline, no gates.

    A forced run of tonight's batch still counts dependencies from the night's
    last tip: the night it is reached for is a night things are being held, and
    on the date cutoff a game log that fails in this batch would leave its
    dependents running on last night's success (and that run would then count
    as theirs for the rest of the night). A day without games has no last tip,
    nor does a backfill: both keep the date rule. A forced batch sets no due
    time; the night's own looks go on as they were.
    """
    from db.models.nba.games import Game

    nba_date = nba_date_et(datetime.now(pytz.timezone("US/Eastern")))
    since: Optional[datetime] = None
    if backfill is None:
        latest_game_time = await run_in_db_thread(Game.get_latest_game_time_on_date, nba_date)
        if latest_game_time:
            since = tonight_since(nba_date, latest_game_time)

    names = [cls.config.name for cls in get_pipelines_by_category(PipelineCategory.POST_GAME)]
    decisions = {name: {"decision": "run", "reason": "forced"} for name in names}
    target_date = backfill or nba_date
    return await _dispatch_post_game(
        target_date, names, decisions, since, forced=True, backfill=backfill is not None
    )


async def _look_at_post_game(night: date, final: bool) -> PipelineResponse:
    """One look at one night: run what is due, and set when the night is next due."""
    from core.settings import settings
    from db.models.nba.games import Game
    from pipelines.extractors.nba_api import NBAApiExtractor

    eastern = pytz.timezone("US/Eastern")
    keys = date_keys([night])

    latest_game_time = await run_in_db_thread(Game.get_latest_game_time_on_date, night)
    if not latest_game_time:
        log.info("post_game_no_games", nba_date=str(night))
        await run_in_db_thread(bus.cancel_due, POST_GAME_DUE, keys)
        await run_in_db_thread(_plan_next_post_game_night, night)
        return PipelineResponse(
            status=ApiStatus.SUCCESS,
            message=f"No games scheduled for NBA date {night}",
        )

    # One ESPN watermark observation per look at a night with games, before any
    # gate can return early (docs/PENDING_PROD_CHECKS.md #4). With the polls
    # gone it samples the night's looks only: the first after the games, the
    # 02:00 CST gate and the ESPN waits around it. The gate below is handed the
    # result rather than making a second request.
    observed = await run_in_db_thread(probe_espn_watermark)

    now = datetime.now(pytz.utc)
    window = post_game_window(
        now.astimezone(eastern).replace(tzinfo=None),
        latest_game_time,
        night,
        settings.estimated_game_duration_minutes,
        settings.post_game_pipeline_window_minutes,
        # However early the last tip, the window outlasts ESPN's nightly
        # batch, so the ESPN-gated snapshot still gets its looks.
        closes_no_earlier_than=post_game_close_floor(night),
    )
    since = tonight_since(night, latest_game_time)
    # A minute past the close, so the look it brings finds the window closed.
    window_close = eastern.localize(window.closes_at)
    sweep_at = window_close + timedelta(minutes=1)

    if window.closed:
        answer = await _close_post_game_night(night, since, window_closed=True)
        await run_in_db_thread(bus.cancel_due, POST_GAME_DUE, keys)
        await run_in_db_thread(_plan_next_post_game_night, night)
        return answer

    # A night whose looks have begun is past this check: a look records a batch
    # only once the games are final. Unknown (the batch table unreadable) is
    # not begun: the scoreboard is asked.
    final = final or bool(await run_in_db_thread(PipelineBatch.started, "post_game", night))
    if not final:
        # Not from live stats, and the night not begun (the fallback look, or a
        # call by hand): the scoreboard says whether the games are over. Not
        # yet: the next look is in 15 minutes, or at the fallback time if that
        # is later (a look long before the games could be over waits for it).
        # Before the window opens it is not asked at all: before the night's
        # games the scoreboard can still show the night before, and a scoreboard
        # on another date reads as final.
        fallback_at = eastern.localize(window.opens_at) + POST_GAME_FALLBACK_AFTER_OPEN
        retry_at = min(max(now + POST_GAME_RETRY, fallback_at), sweep_at)
        if window.state == "before":
            log.info("post_game_before_window", nba_date=str(night), next_look=retry_at.isoformat())
            await _post_game_due(keys, retry_at)
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message=f"Window not open yet for {night}; looks again at {_et(retry_at)}",
            )
        nba_extractor = NBAApiExtractor()
        try:
            all_final = await asyncio.to_thread(nba_extractor.check_all_games_final, night)
        except Exception as e:
            log.error("post_game_scoreboard_error", nba_date=str(night), error=str(e))
            await _post_game_due(keys, retry_at)
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message=f"Live scoreboard check failed; looks again at {_et(retry_at)}",
            )
        if not all_final:
            log.info("post_game_games_not_final", nba_date=str(night), next_look=retry_at.isoformat())
            await _post_game_due(keys, retry_at)
            return PipelineResponse(
                status=ApiStatus.SUCCESS,
                message=f"Games still in progress; looks again at {_et(retry_at)}",
            )

    look = await run_in_db_thread(_look_at_post_game_night, night, since, observed, now)
    for name, decision in look.decisions.items():
        log.info("post_game_pipeline_decision", pipeline=name, nba_date=str(night), **decision)

    if look.run:
        # The batch's end looks again (a due time of now, over this one); this
        # one is for a batch that never ends (the process restarts under it),
        # in the window while there is time: a run the restart marked failed is
        # retried then. Near the close, 15 minutes on if that is still inside.
        await _post_game_due(keys, min(look.next_at(sweep_at), _recovery_look(now, window_close)))
        return await _dispatch_post_game(night, list(look.run), look.decisions, since)

    if look.complete:
        log.info("post_game_all_complete", nba_date=str(night))
        await _record_batch("post_game", night, ALL_SKIPPED, "already_complete", look.decisions)
        await _close_post_game_night(night, since, window_closed=False)
        await run_in_db_thread(bus.cancel_due, POST_GAME_DUE, keys)
        await run_in_db_thread(_plan_next_post_game_night, night)
        return PipelineResponse(
            status=ApiStatus.SUCCESS,
            message=f"All post-game pipelines already completed for {night}",
        )

    next_at = look.next_at(sweep_at)
    await _post_game_due(keys, next_at)
    reason = "time_gated" if look.time_gated else "waiting"
    log.info("post_game_waiting", nba_date=str(night), reason=reason, next_look=next_at.isoformat())
    await _record_batch("post_game", night, ALL_SKIPPED, reason, look.decisions)
    if look.time_gated:
        return PipelineResponse(
            status=ApiStatus.SUCCESS,
            message=(
                f"Post-game pipelines deferred for {night}: {look.time_gated} waiting for "
                f"earliest_run_time_cst; looks again at {_et(next_at)}"
            ),
        )
    return PipelineResponse(
        status=ApiStatus.SUCCESS,
        message=f"Nothing to run for {night} now; looks again at {_et(next_at)}",
    )


# A dispatched batch's look if its end never comes (the process restarted under
# it). Its end normally looks first; a batch still running then is looked at
# again 15 minutes on.
POST_GAME_BATCH_RECOVERY = timedelta(minutes=30)


def _recovery_look(now: datetime, closes_at: datetime) -> datetime:
    """A dispatched batch's look if its end never comes: 30 minutes on, else 15, inside the window; else the sweep."""
    for after in (POST_GAME_BATCH_RECOVERY, POST_GAME_RETRY):
        if now + after < closes_at:
            return now + after
    return closes_at + timedelta(minutes=1)


async def _post_game_due(keys: dict, at: datetime) -> None:
    """Set the night's next look. Nothing else would ask again, so a write that fails fails the call (503):
    gofer sends the event again, and the look is taken again."""
    if not await run_in_db_thread(bus.emit_due, POST_GAME_DUE, keys, at):
        raise HTTPException(
            status_code=503,
            detail=f"The night's next look ({_et(at)}) could not be set; ask again",
        )


def _look_at_post_game_night(
    night: date, since: datetime, observed: Optional["EspnObservation"], now: datetime
) -> NightLook:
    """What one look knows of each post-game pipeline, and what it decides. Blocking (DB, ESPN)."""
    from db.models.pipeline_run import PipelineRun

    pipelines = []
    for cls in get_pipelines_by_category(PipelineCategory.POST_GAME):
        name = cls.config.name
        running = PipelineRun.is_running(name)
        not_before = (
            earliest_run_at(night, cls.config.earliest_run_time_cst)
            if cls.config.earliest_run_time_cst is not None
            else None
        )
        succeeded = PipelineRun.was_successful_on_date(name, night, after=since)
        last = PipelineRun.last_run_since(name, since)
        last_started = _as_utc(last[0]) if last is not None else None
        gate = None
        if cls.config.espn_gated and not running and (not_before is None or now >= not_before):
            # The ESPN gate subsumes dedup for these pipelines: "every team's
            # stored watermark already covers ESPN's current period" is a
            # stronger statement than "a run succeeded", because a run that
            # succeeded before ESPN's batch landed wrote stale totals. It is
            # handed the success and attempt counts so it can stop retrying.
            gate = _espn_scoring_period_advanced(
                night, observed, succeeded, PipelineRun.count_since(name, since)
            )
        pipelines.append(NightPipeline(
            name=name,
            depends_on=tuple(cls.config.depends_on or ()),
            running=running,
            succeeded=succeeded,
            failed_at=last_started if last is not None and last[1] == "failed" else None,
            last_started_at=last_started,
            not_before=not_before,
            espn_gate=gate,
        ))
    return look_at_night(pipelines, now, espn_fallback_at(night), _night_period(night))


def _as_utc(at: datetime) -> datetime:
    """A stored time as aware UTC. nba.pipeline_runs.started_at is timestamptz,
    so Postgres hands back an aware time; a naive one is read as UTC."""
    return pytz.utc.localize(at) if at.tzinfo is None else at.astimezone(pytz.utc)


def _night_period(night: date) -> Optional[int]:
    """ESPN's scoring period for the night (its batch moves ESPN one past it), or None outside the season."""
    from services import schedule_service

    try:
        return schedule_service.season_day(night)
    except Exception as e:
        log.warning("post_game_night_period_unknown", nba_date=str(night), error=str(e)[:200])
        return None


async def _dispatch_post_game(
    nba_date: date,
    names: list[str],
    decisions: dict[str, dict],
    since: Optional[datetime],
    *,
    forced: bool = False,
    backfill: bool = False,
) -> PipelineResponse:
    """Record the batch and start it in the background; its end looks at the night again."""
    job_manager = get_job_manager()
    job = await job_manager.create_job(len(names))
    batch = await _record_batch(
        "post_game", nba_date, DISPATCHED, "dispatched", decisions, job_id=job.job_id, forced=forced
    )
    asyncio.create_task(
        _run_pipelines_background(
            job.job_id,
            date_override=nba_date if backfill else None,
            pipeline_names=names,
            nba_date=nba_date,
            batch_id=batch,
            # The same cutoff the look uses for "tonight". None for a backfill,
            # which keeps the date-based rule.
            dependencies_since=since,
            after=functools.partial(
                _after_post_game_batch, nba_date, since, look_again=not forced
            ),
        )
    )
    log.info(
        "post_game_triggered",
        nba_date=str(nba_date),
        job_id=job.job_id,
        pipeline_count=len(names),
        pipelines=names,
        forced=forced,
    )
    return PipelineResponse(
        status=ApiStatus.SUCCESS,
        message=f"Post-game pipelines triggered for {nba_date}. Job ID: {job.job_id}",
    )


async def _after_post_game_batch(
    night: date, since: Optional[datetime], succeeded: set[str], *, look_again: bool
) -> None:
    """The end of a post-game batch: record the night's game logs once, and look at the night again.

    `game_logs.stored {dates}` is recorded once a night, by the first batch
    that ends with every one of GAME_LOG_PIPELINES run for the night (in this
    batch, or earlier tonight), and only if no event for the night is on the
    bus yet: a batch whose process restarted before it got here leaves the
    event to the next batch's end, or to the look that closes the night.
    gofer reprices the engine on it, and after the 03:15 ET day turn it
    also sets the morning's boards due now (before it, the day-turn clock
    builds them). A forced batch that ran them records it again: it rewrote
    them. A backfill records it when the batch ran them.

    A batch of tonight's looks (not a forced one) then looks again in place of
    a poll: run what its success let through (a due time of now, so gofer
    starts it), or set the next due time, or close the night.
    """
    try:
        stored = await run_in_db_thread(_game_logs_stored, night, since, frozenset(succeeded))
        if stored and look_again:
            await run_in_db_thread(_record_game_logs, night)
        elif stored and succeeded & set(GAME_LOG_PIPELINES):
            await run_in_db_thread(bus.emit, GAME_LOGS_STORED, date_keys([night]))
        if look_again:
            await run_in_db_thread(
                bus.emit_due, POST_GAME_DUE, date_keys([night]), datetime.now(pytz.utc)
            )
    except Exception as e:
        # A batch's data stands whatever happens here; the due time set when it
        # was dispatched still brings the night's next look.
        log.error("post_game_after_batch_failed", nba_date=str(night), error=str(e)[:300])


def _next_night_since(night: date) -> Optional[datetime]:
    """Where the next game night's runs start (its last tip, naive UTC), or None. Blocking DB.

    The end of `night`'s runs, as `tonight_since` is their start.
    """
    from db.models.nba.games import Game

    following = Game.next_game_date_after(night)
    if following is None:
        return None
    latest_game_time = Game.get_latest_game_time_on_date(following)
    if latest_game_time is None:
        return None
    return tonight_since(following, latest_game_time)


def _record_game_logs(night: date) -> None:
    """`game_logs.stored` for the night, unless it is on the bus already; then the morning's boards. Blocking DB."""
    if bus.emit_once(GAME_LOGS_STORED, date_keys([night])):
        _morning_boards_due_after_game_logs(night)


def _game_logs_stored(night: date, since: Optional[datetime], in_batch: frozenset) -> bool:
    """Has every game-log pipeline run for `night` (in this batch, or since the last tip)? Blocking DB."""
    from db.models.pipeline_run import PipelineRun

    return all(
        name in in_batch
        or (since is not None and PipelineRun.was_successful_on_date(name, night, after=since))
        for name in GAME_LOG_PIPELINES
    )


def _morning_boards_due_after_game_logs(night: date) -> None:
    """After the day turn the clock has already been: the morning's boards are due now. Blocking DB."""
    eastern = pytz.timezone("US/Eastern")
    morning = night + timedelta(days=1)
    turn = eastern.localize(datetime.combine(morning, DAILY_RANKINGS_AT_ET))
    now = datetime.now(pytz.utc)
    # Only on that morning: a later day's boards are that day's own.
    if now >= turn and daily_rankings_today(now) == morning:
        bus.emit_due(DAILY_RANKINGS_DUE, date_keys([morning]), now)


def _plan_next_post_game_night(after: date) -> None:
    """The next game night's fallback look, an hour after its window's estimated opening. Blocking DB.

    Normally live stats starts that night (`slate.final`) and its own looks
    replace this due time; this is the night's look if live stats never says
    final. A night that has already begun is left as it is.
    """
    from core.settings import settings
    from db.models.nba.games import Game

    night = Game.next_game_date_after(after)
    # Unknown (the batch table unreadable) is planned: a fallback look over a
    # begun night's due time only moves its next look.
    if night is None or PipelineBatch.started("post_game", night) is True:
        return
    latest_game_time = Game.get_latest_game_time_on_date(night)
    if latest_game_time is None:
        return
    opens_at = datetime.combine(night, latest_game_time) + timedelta(
        minutes=settings.estimated_game_duration_minutes
    )
    fallback_at = pytz.timezone("US/Eastern").localize(opens_at) + POST_GAME_FALLBACK_AFTER_OPEN
    bus.emit_due(POST_GAME_DUE, date_keys([night]), fallback_at)


def _et(moment: datetime) -> str:
    """A due time as the answer shows it: Eastern, to the minute."""
    return moment.astimezone(pytz.timezone("US/Eastern")).strftime("%H:%M ET")


async def _close_post_game_night(
    nba_date: date, since: datetime, *, window_closed: bool
) -> PipelineResponse:
    """The night's last word: did every post-game pipeline actually run?

    Written once a night, by the first look that finds every pipeline run, or
    by the look the window's close brings — `PipelineBatch.swept` is the
    latch, durable so it survives a redeploy. A success counts for the night
    if it started after the night's last tip and before the next game night's
    (a night's due event can be late, and by then the next night has run).
    Anything that never succeeded is written into the row and alerted once,
    and since the morning's boards wait for the night's season lines, a night
    that never stored them sets the boards due at 10 AM ET, when they are
    built on what there is. A night that stored them and whose
    `game_logs.stored` is not on the bus (the batch's process restarted before
    its end) records it here.

    This is the check that was missing when `daily_matchup_scores` went five
    days without running (PENDING_PROD_CHECKS #3): every individual poll
    correctly decided there was nothing to do, and nothing ever asked whether
    the night as a whole had come up empty.
    """
    from db.models.pipeline_run import PipelineRun

    def _survey() -> Optional[dict[str, dict]]:
        if PipelineBatch.swept("post_game", nba_date):
            return None
        before = _next_night_since(nba_date)
        return {
            cls.config.name: {
                "status": (
                    "success"
                    if PipelineRun.was_successful_on_date(
                        cls.config.name, nba_date, after=since, before=before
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
        log.info("post_game_window_closed_complete", nba_date=str(nba_date), window_closed=window_closed)

    # Before the latch: a look that dies between the two surveys again, and
    # the event is recorded once whichever look records it.
    if not set(missing) & set(GAME_LOG_PIPELINES):
        await run_in_db_thread(_record_game_logs, nba_date)
    else:
        eastern = pytz.timezone("US/Eastern")
        morning = nba_date + timedelta(days=1)
        at = eastern.localize(
            datetime.combine(morning, time(DAILY_RANKINGS_WAIT_UNTIL_HOUR_ET))
        )
        await run_in_db_thread(
            bus.emit_due, DAILY_RANKINGS_DUE, date_keys([morning]), max(at, datetime.now(pytz.utc))
        )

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

    if not window_closed:
        return PipelineResponse(
            status=ApiStatus.SUCCESS,
            message=f"Every post-game pipeline ran for {nba_date}; the night is closed",
        )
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


@router.post("/news", response_model=PipelineResponse)
async def trigger_news(
    _: str = Security(verify_pipeline_token),
) -> PipelineResponse:
    """
    Trigger the news feed pipeline: ESPN's injury notes and per-player news,
    Rotowire and RealGM into nba.news_items, linked to the players and teams
    each item is about.

    Called every 5 minutes by the 'news' cron job (an outside-source poll).
    No gate: each tick reads its share of the sources (pipelines/news_feed.py).

    What follows a stored item is not started here. The store records
    `news.to_read` with the items the news-claims reader reads, and the
    backend's trigger on the item's player links records `dime.news` for an
    item about a player on a roster Dime listens on (backend migration 0075);
    gofer's event jobs answer each.
    """
    result = await run_pipeline("news_feed")
    return PipelineResponse(status=result.status, message=result.message, data=result)


async def _news_claims_idle() -> Optional[str]:
    """Why the news-claims reader has nothing to ask, or None when it should run."""
    return await run_in_db_thread(news_claims_idle_reason)


# A reader run can leave work: its cap (news_claims_max_per_run), its time budget, a failed request,
# a claim it could not write. Only the feed's `news.to_read` starts it otherwise, and the next item
# it reads can be hours away, so such a run sets its own next look: soon when it got something done,
# later when it got nothing done (a provider down, an item it can't ask about), so it never spins.
NEWS_CLAIMS_FOLLOW_UP = timedelta(minutes=5)
NEWS_CLAIMS_FOLLOW_UP_STUCK = timedelta(minutes=30)


async def _news_claims_next_look(result: Optional[PipelineResult]) -> None:
    """After a run: one that left work (nothing holds the reader, and a pair is still unread or a
    claim unwritten) sets `news.to_read` due again; one that left none drops any look it had set.
    Never raises: the next item the feed stores starts the reader anyway."""
    try:
        if await _news_claims_idle() is not None:
            await run_in_db_thread(bus.cancel_due, NEWS_TO_READ, {})
            return
        progressed = result is not None and (result.records_processed or 0) > 0
        at = datetime.now(timezone.utc) + (NEWS_CLAIMS_FOLLOW_UP if progressed else NEWS_CLAIMS_FOLLOW_UP_STUCK)
        await run_in_db_thread(bus.emit_due, NEWS_TO_READ, {}, at)
    except Exception as exc:
        log.warning("news_claims_next_look_failed", error=f"{type(exc).__name__}: {exc}")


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

    Called by gofer's 'news-claims' event job on each `news.to_read`
    event (the news feed stored an item this reads; backend migration 0075),
    and answers when the run is done. A run that leaves work (its cap, its
    time budget, a failed request, a claim not written) sets `news.to_read`
    due again for itself, in 5 minutes, or 30 when it got nothing done; one
    that leaves none drops that look.
    Each request costs a little, and nothing is asked without an OpenRouter
    key, with the reader switched off, or once the month's cap is spent (the
    run is then skipped, no run row); `force` runs it anyway, and the run then
    says why it asked nothing.
    """
    if not force:
        reason = await _news_claims_idle()
        if reason:
            await run_in_db_thread(bus.cancel_due, NEWS_TO_READ, {})
            return PipelineResponse(status=ApiStatus.SKIPPED, message=f"Nothing to ask ({reason})")
    result = await run_pipeline("news_claims")
    await _news_claims_next_look(result)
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
    Read the live box scores into nba.live_player_stats, and answer with the
    night as the run left it.

    Called every 5 seconds by gofer's live-stats job while a game is on.
    Self-gates against the game schedule: returns at once, without a run, if no
    games are scheduled today, if it is more than 15 minutes before tip-off, or
    once every game is final and stored. Those answers say `quiet`, and gofer
    then asks every 15 seconds until one isn't.

    After a run the answer carries the night's `sheet` (services/live_sheet.py),
    which gofer hands to the live wire for the open screens, and names the games
    whose plays are due (`plays_due`), which gofer then asks for on their own. The
    answer is part of this service's contract (schemas/live_stats.py).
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

    # The run that leaves every game of the night final and stored says so,
    # once: `slate.final {dates}` starts the night's post-game batch (gofer's
    # post-game job). Every later call returns above without a run, so this is
    # the only run that finds the night newly complete. Asked only when the check
    # above found no live row (`stored` is None while one is open, and a run
    # cannot close a game and settle it at once: a game settles minutes after its
    # final is stored), so the polls while games are on read nothing more. Not
    # when the check could not be read either: the night may have been complete
    # already, and the post-game route's own fallback look still finds it.
    if stored is not None:
        try:
            now_stored = await run_in_db_thread(stored_final_night, game_date, slate)
        except Exception as e:
            log.warning("live_stats_stored_final_check_failed", error=str(e))
            now_stored = None
        if now_stored is not None and now_stored.complete:
            log.info("live_stats_slate_final", game_date=str(game_date), games=len(now_stored.seen))
            await run_in_db_thread(bus.emit, SLATE_FINAL, date_keys([game_date]))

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
    after=None,
    options: Optional[dict[str, dict]] = None,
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
    after: awaited last, with the names that succeeded in this batch: what the
        batch's end starts (the post-game night's next look).
    options: each pipeline's run options, by name (the pre-game route's
        `team_ids`).

    Returns each pipeline's outcome by name (the pre-game route awaits it to tell a
    run that never started, its lock held elsewhere, from one that ran). A name
    missing never started: the job died before it.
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
                # Only the pre-game route passes options; the other batches call as before
                own = (options or {}).get(name)
                extra = {"options": own} if own is not None else {}
                result = await run_pipeline(name, date_override=date_override, nba_date=nba_date, **extra)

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
                # No connection for the record (close itself never raises): the
                # batch's end still records its game logs and looks again.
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

    Any dispatch failing answers **502** `{status: "error", data: outcomes}` (so the
    gofer records a failure and its streak alert can fire) and posts a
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
    task = asyncio.create_task(coro)
    _POSTSEASON_RUNS.add(task)
    task.add_done_callback(_POSTSEASON_RUNS.discard)


@router.post("/playoffs", response_model=PipelineResponse)
async def trigger_playoffs(
    _: str = Security(verify_pipeline_token),
    body: Optional[JobEvents] = Body(None),
) -> PipelineResponse:
    """
    Trigger the playoff bracket pipeline, then the postseason box scores.

    Fetches current NBA playoff series standings from NBA Stats API (SeriesStandings)
    and upserts to nba.playoff_series. Then starts game_history with no options:
    this season's play-in and playoff games and box scores, reloaded whole. It
    runs in the background because two whole-postseason calls can outlast
    gofer's 30 s request; its run has its own row in nba.pipeline_runs
    and alerts on failure like any run. The response is the bracket's.

    gofer calls it on `playoffs.due` (services/calendar_looks.py; backend
    migration 0075): the two run only on a postseason morning (the night just
    played is in the postseason after this season's last regular-season night),
    and either way the route writes its next look first: each postseason
    morning at 06:00 UTC, before the postseason its first morning, otherwise
    again in 30 days. A next look that can't be written answers 503 before
    anything runs, so the event sent again runs the two once. Whether the
    morning is a postseason one is read at the look's due time, so a late
    delivery reads the morning it was for. With no body (by hand, or a
    gofer still on its old daily clock) the two run as they always did
    (game_history idles outside the postseason), and the next look is written
    too; there a look that can't be written is logged, and the two still run.
    """
    now = _calendar_now()
    last_regular = await run_in_db_thread(_last_regular_night)
    # The next look first: one that can't be written answers 503 before anything runs, so the event
    # sent again never runs the two twice
    at = calendar_looks.next_playoffs_look(last_regular, now)
    if not await run_in_db_thread(bus.emit_due, calendar_looks.PLAYOFFS_DUE, {}, at):
        if body is not None:
            raise HTTPException(status_code=503, detail=f"The next playoffs look ({_et(at)}) could not be set; ask again")
        # By hand: the run goes ahead; the pending look (0075's, or the last one set) still holds
        log.warning("playoffs_next_look_not_set", at=at.isoformat())
    result = None
    # Decided from when the look was due, so one delivered late (gofer down, catching up) reads
    # the morning it was for
    if body is None or calendar_looks.in_postseason(last_regular, _due_time(body, calendar_looks.PLAYOFFS_DUE, now)):
        result = await run_pipeline("playoff_bracket")
        _start_in_background(run_pipeline("game_history"))
    if result is None:
        return PipelineResponse(status=ApiStatus.SKIPPED, message=f"Not a postseason morning; next look {_et(at)}")
    return PipelineResponse(
        status=result.status,
        message=result.message,
        data=result,
    )


def _calendar_now() -> datetime:
    """Now, for the calendar jobs' looks (tests move it)."""
    return datetime.now(timezone.utc)


def _due_time(body: Optional[JobEvents], kind: str, now: datetime) -> datetime:
    """When the look a call answers was due: the earliest due time among its events of `kind`;
    `now` for a call without one."""
    times = [e.due_at if e.due_at.tzinfo else e.due_at.replace(tzinfo=timezone.utc)
             for e in (body.events if body is not None else []) if e.kind == kind and e.due_at is not None]
    return min(times) if times else now


def _last_regular_night() -> Optional[date]:
    """This season's last regular-season night (nba.games), or None before its schedule is stored. Blocking DB."""
    from core.settings import settings
    from pipelines.game_history import GameHistoryPipeline

    return GameHistoryPipeline._last_regular_night(settings.nba_season)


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
    body: Optional[JobEvents] = Body(None),
) -> PipelineResponse:
    """
    Trigger the preseason-market pipeline.

    Snapshots ESPN draft ranks, auction values, and real-draft crowd averages
    (ADP, average auction price) into nba.draft_market — plus projected stat
    lines into nba.player_projections once ESPN publishes them — then
    cv-projection, which is built on the day's ESPN line and gates itself on
    the same window. Both no-op outside the Aug 15 – Oct 31 window and while
    the league has not rolled to the target season.

    gofer calls it on `preseason_market.due` (services/calendar_looks.py;
    backend migration 0075): inside the window (at the look's due time, so a
    late delivery reads the day it was for) the two run, outside it nothing
    does, and either way the route first writes its next look (11:00 UTC each
    day of the window, else the window's next opening). A next look that can't
    be written answers 503 before anything runs, so the event sent again runs
    the snapshot once. The day's rosters come
    from player-profiles' own clock five minutes before (every player's
    current team, a new signing's nba.players row), so the snapshot can attach
    ESPN's rank and line to him.

    With no body (by hand, the dashboard's Run, or a gofer still on its
    old daily clock) it runs as it always did: player-profiles first, then the
    two, each whatever the one before it did; and it writes the next look too
    (a look that can't be written is logged there, and the chain still runs).
    The response is the market run's.
    """
    now = _calendar_now()
    options = {"league_id": league_id} if league_id is not None else None
    # The next look first: one that can't be written answers 503 before anything runs, so the event
    # sent again never runs the snapshot twice
    at = calendar_looks.next_preseason_look(now)
    if not await run_in_db_thread(bus.emit_due, calendar_looks.PRESEASON_MARKET_DUE, {}, at):
        if body is not None:
            raise HTTPException(status_code=503, detail=f"The next preseason look ({_et(at)}) could not be set; ask again")
        # By hand: the run goes ahead; the pending look (0075's, or the last one set) still holds
        log.warning("preseason_next_look_not_set", at=at.isoformat())
    # Decided from when the look was due, so one delivered late reads the day it was for
    due = _due_time(body, calendar_looks.PRESEASON_MARKET_DUE, now)
    if body is not None and date is None and not preseason_market_window(nba_date_et(due)).run:
        result = None
    else:
        profiles = await run_pipeline("player_profiles") if body is None else None
        result = await run_pipeline("preseason_market", date_override=date, options=options)
        projection = await run_pipeline("cv_projection", date_override=date)
        log.info(
            "preseason_chain_complete",
            player_profiles=profiles.status if profiles is not None else "own_clock",
            preseason_market=result.status, cv_projection=projection.status,
        )
    if result is None:
        return PipelineResponse(status=ApiStatus.SKIPPED,
                                message=f"Outside the draft-prep window; next look {_et(at)}")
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
    body: Optional[JobEvents] = Body(None),
) -> PipelineResponse:
    """
    Trigger the morning's rankings: the live-projection pipeline (every
    player's line for each game left), then the daily-rankings pipeline: Court
    Vision's two standard boards (points and 9-cat, from the backend, which
    reads that projection) and ESPN's ranks that morning, into
    nba.daily_rankings.

    gofer's 'daily-rankings' job calls it at 03:15 ET, once the
    backend's day has turned (DAILY_RANKINGS_AT_ET), and when
    `daily_rankings.due {dates}` comes due. Gates on the calendar and on the
    day (no run row): outside the regular season there is nothing to store, and
    once today's boards and ESPN's ranks are both in there is nothing to do. A
    call before last night's box scores have landed, or while the batch that
    writes them is not done, fails as waiting and sets the boards due at 10 AM
    ET; the post-game batch that stores them sets them due at once over that.
    Any other failure, or a wait once the night's box scores are in, is due
    again sooner (_daily_rankings_again).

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
    yesterday's projection and, kept for the day, never see today's. They are
    due again five minutes later.

    `force` skips both gates and those waits, and replaces today's rows.
    Between midnight and 3 AM ET the backend's day is still yesterday, and a
    run then, forced or not, stores nothing: yesterday morning's projection
    and boards are never replaced by ones that have seen last night's games.

    Once the boards are stored, the model-score pipeline is started in the
    background: how the stored lines did on the nights since. Nothing waits
    for it, and the next morning's run makes up for one that failed.
    """
    if not force:
        reason = await _daily_rankings_idle()
        if reason:
            return PipelineResponse(status=ApiStatus.SKIPPED, message=reason)
    options = {"force": True} if force else None
    projection = await run_pipeline("live_projection", options=options)
    if projection.status == ApiStatus.SKIPPED:
        log.info("daily_rankings_projection_in_progress", live_projection=projection.message)
        if not force:
            await _daily_rankings_again(projection, lock_held=True)
        return PipelineResponse(
            status=ApiStatus.SKIPPED,
            message=f"Today's projection is being built by another run; the boards wait for it ({projection.message})",
            data=projection,
        )
    if projection.status == ApiStatus.ERROR and not force and daily_rankings_now().hour < DAILY_RANKINGS_WAIT_UNTIL_HOUR_ET:
        log.info("daily_rankings_wait_for_projection", live_projection=projection.message)
        await _daily_rankings_again(projection)
        return PipelineResponse(status=projection.status, message=projection.message, data=projection)
    result = await run_pipeline("daily_rankings", options=options)
    log.info("daily_rankings_chain_complete", live_projection=projection.status, daily_rankings=result.status)
    if result.status == ApiStatus.ERROR and not force:
        await _daily_rankings_again(result)
    if result.status == ApiStatus.SUCCESS:
        _start_in_background(run_pipeline("model_score"))
    return PipelineResponse(status=result.status, message=result.message, data=result)


@router.post("/model-score", response_model=PipelineResponse)
async def trigger_model_score(
    _: str = Security(verify_pipeline_token),
    force: bool = Query(False, description="Score every night of the season again, not only the ones with no score."),
) -> PipelineResponse:
    """
    Trigger the model-score pipeline: how far off the live projection's lines
    and chances to play were on every night since that has no score yet, and
    on the last few nights again, into nba.model_scores.

    It has no cron job of its own: the daily-rankings trigger starts it in the
    background once the day's boards are stored. This route is the same run on
    demand.
    """
    result = await run_pipeline("model_score", options={"force": True} if force else None)
    return PipelineResponse(status=result.status, message=result.message, data=result)


# How soon the morning's boards are due again after a call that could not build them.
DAILY_RANKINGS_LOCK_RETRY = timedelta(minutes=5)      # another run holds the projection's lock
DAILY_RANKINGS_WAIT_RETRY = timedelta(minutes=15)     # waiting, with the night's box scores in
DAILY_RANKINGS_ERROR_RETRY = timedelta(minutes=30)    # the backend or ESPN could not be read
DAILY_RANKINGS_LAST_RETRY_HOUR_ET = 23                # none set later than this: the next day starts fresh


async def _daily_rankings_again(result, *, lock_held: bool = False) -> None:
    """Set the morning's boards due again after a call that could not build them.

    Waiting for last night's box scores (`DataNotReady`) before 10 AM ET sets
    10 AM ET, when they are built on what there is; the post-game batch that
    stores the box scores sets them due at once (and replaces this). If those
    box scores are already in, the wait is for something else (the batch's
    run was being written during the read), so 15 minutes. Another run holding
    the projection's lock: 5 minutes. A failure: 30 minutes.
    """
    eastern = pytz.timezone("US/Eastern")
    now = datetime.now(pytz.utc)
    today = daily_rankings_today()
    keys = date_keys([today])
    waiting = (result.error or "").startswith("DataNotReady")
    if waiting and not lock_held and daily_rankings_now().hour < DAILY_RANKINGS_WAIT_UNTIL_HOUR_ET:
        # Set first, then read: a post-game batch that stores the box scores
        # after the read sets the boards due now over this; one that stored
        # them before it is seen here.
        at = eastern.localize(datetime.combine(today, time(DAILY_RANKINGS_WAIT_UNTIL_HOUR_ET)))
        await run_in_db_thread(bus.emit_due, DAILY_RANKINGS_DUE, keys, at)
        try:
            stored = await run_in_db_thread(_last_nights_game_logs_stored, today)
        except Exception as e:
            # 10 AM stands; the call's own answer is what it was.
            log.error("daily_rankings_game_logs_read_failed", today=str(today), error=str(e)[:300])
            return
        if not stored:
            return
        at = now + DAILY_RANKINGS_WAIT_RETRY
    elif lock_held:
        at = now + DAILY_RANKINGS_LOCK_RETRY
    else:
        at = now + DAILY_RANKINGS_ERROR_RETRY
    if at.astimezone(eastern).date() != today or at.astimezone(eastern).hour >= DAILY_RANKINGS_LAST_RETRY_HOUR_ET:
        log.info("daily_rankings_no_retry_today", today=str(today))
        return
    await run_in_db_thread(bus.emit_due, DAILY_RANKINGS_DUE, keys, at)


def _last_nights_game_logs_stored(today: date) -> bool:
    """Has the night before `today` stored its game log and season lines? True with no games. Blocking DB."""
    from db.models.nba.games import Game

    night = today - timedelta(days=1)
    latest_game_time = Game.get_latest_game_time_on_date(night)
    if latest_game_time is None:
        return True
    return _game_logs_stored(night, tonight_since(night, latest_game_time), frozenset())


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


@router.post("/analyst", response_model=PipelineResponse)
async def trigger_analyst(
    _: str = Security(verify_pipeline_token),
    wait: bool = Query(
        False,
        description="Answer with the run's result instead of starting it in the background (it takes minutes).",
    ),
    if_due: bool = Query(
        False,
        description="Start it only when it is due: today's projection and boards stored, no run going and none "
                    "succeeded today (gofer's 'analyst' job).",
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

    gofer's 'analyst' job calls it with `if_due` on each `boards.stored`
    event (a write to nba.daily_rankings, migration 0067) and on two clock
    ticks after the morning build, which start a run again after a failed one:
    it starts only once the day's projection and boards are stored, no run is
    going and none has succeeded today, and otherwise answers skipped with the
    reason (no run row). Without `if_due` it is the same run on demand, and a
    run on demand is never a second bill: a player whose facts are the ones
    his last completed read saw is not read again. The run takes minutes, so
    the route answers at once unless `wait` is set; the reads show in the
    projections editor's digest as they finish.
    """
    if if_due:
        reason = await run_in_db_thread(_analyst_idle_reason, daily_rankings_today())
        if reason:
            return PipelineResponse(status=ApiStatus.SKIPPED, message=f"The analyst is not due ({reason})")
    if wait:
        result = await run_pipeline("analyst")
        return PipelineResponse(status=result.status, message=result.message, data=result)
    _start_in_background(run_pipeline("analyst"))
    return PipelineResponse(status=ApiStatus.SUCCESS, message="The analyst's morning run was started")
