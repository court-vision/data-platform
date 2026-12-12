"""
Pipeline Configuration

Immutable configuration dataclass for pipeline metadata.
"""

from dataclasses import dataclass, field
from datetime import time
from enum import Enum
from typing import Optional


class PipelineCategory(str, Enum):
    """Which trigger group a pipeline belongs to.

    PRE_GAME  — runs before today's games (POST /pipelines/pre-game)
    LIVE      — runs every 15 s during active games (POST /pipelines/live-stats)
    POST_GAME — runs after last night's games complete (POST /pipelines/post-game)
    SCHEDULED — runs on a fixed, hardcoded cron schedule (own Railway service)
    """

    PRE_GAME = "pre_game"
    LIVE = "live"
    POST_GAME = "post_game"
    SCHEDULED = "scheduled"


# cron-runner job that fires each category's batch endpoint (names are
# cron-runner's, internal/jobs/registry.go). SCHEDULED has no batch: those
# pipelines name their own job with `PipelineConfig.cron_job`.
CATEGORY_CRON_JOBS: dict[PipelineCategory, str] = {
    PipelineCategory.PRE_GAME: "pre-game",
    PipelineCategory.LIVE: "live-stats",
    PipelineCategory.POST_GAME: "post-game",
}


@dataclass(frozen=True)
class PipelineConfig:
    """
    Immutable configuration for a pipeline.

    Attributes:
        name: Internal name used for tracking (e.g., "daily_player_stats")
        display_name: Human-readable name (e.g., "Daily Player Stats")
        description: What this pipeline does
        target_table: Primary table this pipeline writes to
        category: Which trigger group this pipeline belongs to
        pre_game_window_minutes: For PRE_GAME pipelines — how many minutes before
            first tip-off this pipeline becomes eligible. None falls back to
            settings.pre_game_window_minutes (global default: 150 min).
        max_retries: Override retry count (None uses settings default)
        retry_base_delay: Override base delay (None uses settings default)
        retry_max_delay: Override max delay (None uses settings default)
        timeout_seconds: Maximum time for pipeline execution
        allow_concurrent: Whether multiple instances can run simultaneously
        depends_on: Pipeline names that must complete first
        trigger_slug: Last segment of this pipeline's own trigger route
        cron_job: cron-runner job that fires this pipeline, when it is not the
            category's batch job
        force_on_run: The dashboard's Run button posts ?force=true to the
            trigger route (one that skips a cron tick with nothing to do)
    """

    name: str
    display_name: str
    description: str
    target_table: str
    category: PipelineCategory

    # Pre-game window override (only meaningful for PRE_GAME pipelines).
    # None falls back to settings.pre_game_window_minutes.
    pre_game_window_minutes: Optional[int] = None

    # Retry configuration (override defaults from settings)
    max_retries: Optional[int] = None
    retry_base_delay: Optional[float] = None
    retry_max_delay: Optional[float] = None

    # Execution constraints
    timeout_seconds: int = 600
    allow_concurrent: bool = False

    # Dependencies (other pipeline names that must complete first)
    depends_on: tuple[str, ...] = field(default_factory=tuple)

    # ESPN batch gate (only meaningful for POST_GAME pipelines).
    # When True, the post-game endpoint delays this pipeline until ESPN's
    # latestScoringPeriod has advanced beyond the last stored baseline,
    # with a 2:30 AM ET time fallback for no-game days.
    espn_gated: bool = False

    # Wall-clock earliest run time gate (CST). Only meaningful for POST_GAME pipelines.
    # When set, the post-game endpoint will not trigger this pipeline until the current
    # CST time is at or after this value. Use to prevent premature execution when an
    # external data source (e.g. ESPN) is known to publish on a fixed schedule.
    # If None, no time gate is applied.
    earliest_run_time_cst: Optional[time] = None

    # Skip the batch-level dedup gate in the pre-game endpoint.
    # Set True for pipelines that manage their own internal dedup (e.g. lineup_alerts
    # uses NotificationLog). Without this, a "success with 0 records" early in the day
    # (outside the notification window) would block all subsequent invocations.
    skip_batch_dedup: bool = False

    # Last path segment of this pipeline's own trigger route,
    # POST /v1/internal/pipelines/{trigger_slug}. Every registered pipeline sets
    # one (tests/api/test_pipeline_registry_metadata.py); the dashboard's Run
    # button posts to it.
    trigger_slug: Optional[str] = None

    # cron-runner job that fires this pipeline, when it is not the category's
    # batch job. SCHEDULED pipelines set it, or leave it None when nothing
    # schedules them. Read it through `cron_job_name`.
    cron_job: Optional[str] = None

    # The dashboard's Run button posts ?force=true to the trigger route. For a
    # route that gates on whether there is work and skips an idle cron tick
    # without a run row (availability, news_claims), so an operator's Run still runs;
    # cron-runner posts the bare route and stays gated. Not for a route whose
    # `force` means something else (cv-projection: outside the preseason window).
    force_on_run: bool = False

    def __post_init__(self):
        """Validate configuration."""
        if not self.name:
            raise ValueError("Pipeline name is required")
        if not self.target_table:
            raise ValueError("Pipeline target_table is required")

    @property
    def cron_job_name(self) -> Optional[str]:
        """The cron-runner job whose runs cover this pipeline, or None."""
        return self.cron_job or CATEGORY_CRON_JOBS.get(self.category)
