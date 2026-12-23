"""
A game night's post-game work, read from the database: when its window is, what each pipeline has done
and what one look at the night decides, and what the night comes to in the end. What acts on it is
services/night_flow.py (and, until the event bus goes, the post-game route).

Blocking (database and ESPN): call through `run_in_db_thread` from a route.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Callable, Iterable, Optional

import pytz

from cv_core.logging import get_logger
from core.settings import settings
from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import WINDOW_CLOSED, PipelineBatch
from cv_core.db.models.pipeline_run import PipelineRun
from pipelines import get_pipelines_by_category
from pipelines.config import PipelineCategory
from pipelines.gates import (
    POST_GAME_FALLBACK_AFTER_OPEN,
    NightLook,
    NightPipeline,
    earliest_run_at,
    espn_fallback_at,
    look_at_night,
    post_game_close_floor,
    post_game_window,
    tonight_since,
)
from cv_core import schedule_service
from services import espn_watermark
from services.alert_service import AlertEvent
from services.espn_watermark import EspnObservation

log = get_logger("post_game")

EASTERN = pytz.timezone("US/Eastern")

# What the engine and the morning's boards read of a night: its game log and its season lines.
GAME_LOG_PIPELINES = ("player_game_stats", "player_season_stats")
# Keyed per NBA date, so this is belt-and-braces over the durable `PipelineBatch.swept` latch: long
# enough that a restart mid-sweep cannot produce a second message for the same night.
INCOMPLETE_DEDUPE = timedelta(hours=12)


# ------------------------------- the night's times ------------------------------- #


@dataclass(frozen=True)
class NightTimes:
    """When a night with games is worked on. The times are aware, `since` apart."""

    state: str               # "before", "open" or "closed", as post_game_window has it
    since: datetime          # the night's last tip, naive UTC: what "ran tonight" is counted from
    closes_at: datetime
    fallback_at: datetime    # an hour after the games' estimated end: the look if live stats never says final

    @property
    def sweep_at(self) -> datetime:
        """A minute past the close, so the look it brings finds the window closed."""
        return self.closes_at + timedelta(minutes=1)


def times(night: date, now: datetime) -> Optional[NightTimes]:
    """The night's times as of `now` (aware), or None when it has no games."""
    latest_game_time = Game.get_latest_game_time_on_date(night)
    if not latest_game_time:
        return None
    window = post_game_window(
        now.astimezone(EASTERN).replace(tzinfo=None),
        latest_game_time,
        night,
        settings.estimated_game_duration_minutes,
        settings.post_game_pipeline_window_minutes,
        # However early the last tip, the window outlasts ESPN's nightly
        # batch, so the ESPN-gated snapshot still gets its looks.
        closes_no_earlier_than=post_game_close_floor(night),
    )
    return NightTimes(
        state=window.state,
        since=tonight_since(night, latest_game_time),
        closes_at=EASTERN.localize(window.closes_at),
        fallback_at=EASTERN.localize(window.opens_at) + POST_GAME_FALLBACK_AFTER_OPEN,
    )


# ------------------------------- one look ------------------------------- #


def _post_game_pipelines() -> list:
    return get_pipelines_by_category(PipelineCategory.POST_GAME)


def look_at(
    night: date, since: datetime, observe: Callable[[], Optional[EspnObservation]], now: datetime
) -> NightLook:
    """What one look knows of each post-game pipeline, and what it decides. `observe` reads ESPN's league
    status, and is called once per pipeline whose ESPN gate is asked."""
    pipelines = []
    for cls in _post_game_pipelines():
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
            gate = espn_watermark.scoring_period_advanced(
                night, observe(), succeeded, PipelineRun.count_since(name, since)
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
    return look_at_night(pipelines, now, espn_fallback_at(night), night_period(night))


def _as_utc(at: datetime) -> datetime:
    """A stored time as aware UTC. nba.pipeline_runs.started_at is timestamptz,
    so Postgres hands back an aware time; a naive one is read as UTC."""
    return pytz.utc.localize(at) if at.tzinfo is None else at.astimezone(pytz.utc)


def night_period(night: date) -> Optional[int]:
    """ESPN's scoring period for the night (its batch moves ESPN one past it), or None outside the season."""
    try:
        return schedule_service.season_day(night)
    except Exception as e:
        log.warning("post_game_night_period_unknown", nba_date=str(night), error=str(e)[:200])
        return None


# ------------------------------- the night's box scores ------------------------------- #


def game_logs_stored(night: date, since: Optional[datetime], in_batch: Iterable[str] = ()) -> bool:
    """Has every game-log pipeline run for `night` (in this batch, or since the last tip)?"""
    return all(
        name in in_batch
        or (since is not None and PipelineRun.was_successful_on_date(name, night, after=since))
        for name in GAME_LOG_PIPELINES
    )


def last_nights_game_logs_stored(today: date) -> bool:
    """Has the night before `today` stored its game log and season lines? True with no games."""
    night = today - timedelta(days=1)
    latest_game_time = Game.get_latest_game_time_on_date(night)
    if latest_game_time is None:
        return True
    return game_logs_stored(night, tonight_since(night, latest_game_time))


# ------------------------------- the night's last word ------------------------------- #


def _next_night_since(night: date) -> Optional[datetime]:
    """Where the next game night's runs start (its last tip, naive UTC), or None.

    The end of `night`'s runs, as `tonight_since` is their start.
    """
    following = Game.next_game_date_after(night)
    if following is None:
        return None
    latest_game_time = Game.get_latest_game_time_on_date(following)
    if latest_game_time is None:
        return None
    return tonight_since(following, latest_game_time)


def survey(night: date, since: datetime) -> dict[str, dict]:
    """Whether each post-game pipeline ran for the night, by name. A success counts for the night if it
    started after the night's last tip and before the next game night's (a night's last look can be late,
    and by then the next night has run)."""
    before = _next_night_since(night)
    return {
        cls.config.name: {
            "status": (
                "success"
                if PipelineRun.was_successful_on_date(cls.config.name, night, after=since, before=before)
                else "never_ran"
            )
        }
        for cls in _post_game_pipelines()
    }


def missing_of(surveyed: dict[str, dict]) -> list[str]:
    """The pipelines a survey found with no successful run."""
    return sorted(name for name, row in surveyed.items() if row["status"] != "success")


def record_close(night: date, surveyed: dict[str, dict]) -> None:
    """The night's closing row, which `PipelineBatch.swept` reads."""
    missing = missing_of(surveyed)
    PipelineBatch.open("post_game", night, WINDOW_CLOSED, "incomplete" if missing else "complete", surveyed,
                       alerted=bool(missing))


def incomplete_alert(night: date, surveyed: dict[str, dict]) -> AlertEvent:
    """What the owners are told of a night whose window closed with pipelines that never ran.

    This is the check that was missing when `daily_matchup_scores` went five days without running
    (PENDING_PROD_CHECKS #3): each poll correctly decided there was nothing to do, and nothing asked
    whether the night as a whole had come up empty.
    """
    missing = missing_of(surveyed)
    return AlertEvent(
        key=f"post_game_incomplete:{night}",
        severity="critical",
        title=f"Post-game pipelines never ran for {night}",
        body=(
            f"The post-game window has closed and {len(missing)} of {len(surveyed)} "
            f"pipelines have no successful run for this NBA date: {', '.join(missing)}. "
            "That data is not coming back on its own — a manual "
            "`?force=true&date=` trigger is the only way to fill it. "
            "Run it before the next slate tips off: season totals have no "
            "as-of date, so a backfill during the games writes tonight's "
            "under the old date."
        ),
        fields={
            "nba_date": str(night),
            "missing": ", ".join(missing),
            "ran": len(surveyed) - len(missing),
        },
        dedupe=INCOMPLETE_DEDUPE,
    )
