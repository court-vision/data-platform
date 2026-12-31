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

    PRE_GAME  — runs before today's games, by hand: the backend does these now, a team at a time
    LIVE      — reads each game every 5 s while it is on (gofer's clock, POST /live-games/nba)
    POST_GAME — runs once the night's games are final (the night's flow, services/steps/night_flow.py)
    SCHEDULED — runs at times of its own: a source's beat, the morning, a calendar day
    """

    PRE_GAME = "pre_game"
    LIVE = "live"
    POST_GAME = "post_game"
    SCHEDULED = "scheduled"


# The job that starts each category (the names are gofer's, internal/jobs/registry.go,
# and its metric job.run has a point for each run). SCHEDULED has no job of its own: those
# pipelines name theirs with `PipelineConfig.cron_job`.
CATEGORY_CRON_JOBS: dict[PipelineCategory, str] = {
    PipelineCategory.PRE_GAME: "pre-game",
    PipelineCategory.LIVE: "live-stats",
    PipelineCategory.POST_GAME: "post-game",
}


# The plan each category is run by (schemas/flows.PlanName). A SCHEDULED pipeline names its own, if it has one.
CATEGORY_PLANS: dict[PipelineCategory, str] = {PipelineCategory.POST_GAME: "night"}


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
        plan: The plan it is run by, when it is not the category's
        without_them_at_et: When it goes ahead without what it depends on (ET, on the plan's date)
        tries: How often it may fail in one plan
        retry_minutes: How long after a failure it is run again
        reprices: The pricing engine reads what it stores
        moves_games: It may write to the schedule (nba.games)
        only_now: Its source only says how things stand now
        trigger_slug: Last segment of this pipeline's own trigger route
        cron_job: the job this pipeline's runs are reported under, when it is
            not the category's
        force_on_run: The dashboard's Run button posts ?force=true to the
            trigger route (one that starts no run when there is nothing to do)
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

    # The plan it is run by (services/steps/plans.py). Read it through `plan_name`. When it is run, tried again and given
    # up on is the flow's to say (gofer's internal/flows/plan.go): what stands here is what only this side knows.
    plan: Optional[str] = None
    without_them_at_et: Optional[time] = None   # None: never without what it depends on
    tries: Optional[int] = None                 # None: until the plan closes. For a run that costs money, or is slow
    retry_minutes: Optional[int] = None         # None: as soon as the flow tries any again
    reprices: bool = False                      # the engine is poked once it has stored something
    moves_games: bool = False                   # what is timed by a tip-off is looked at again when it moved one
    only_now: bool = False                      # a night's is run until the next games begin, and never for an older one

    # ESPN batch gate (only meaningful for POST_GAME pipelines).
    # When True, the night's looks delay this pipeline until ESPN's
    # latestScoringPeriod has advanced beyond the last stored baseline,
    # with a 2:30 AM ET time fallback for no-game days.
    espn_gated: bool = False

    # Wall-clock earliest run time gate (CST). Only meaningful for POST_GAME pipelines.
    # When set, a night's look will not run this pipeline until the current
    # CST time is at or after this value. Use to prevent premature execution when an
    # external data source (e.g. ESPN) is known to publish on a fixed schedule.
    # If None, no time gate is applied.
    earliest_run_time_cst: Optional[time] = None

    # Last path segment of this pipeline's own trigger route,
    # POST /v1/internal/pipelines/{trigger_slug}. Every registered pipeline sets
    # one (tests/api/test_pipeline_registry_metadata.py); the dashboard's Run
    # button posts to it.
    trigger_slug: Optional[str] = None

    # The job this pipeline's runs are reported under, when it is not the
    # category's. SCHEDULED pipelines set it, or leave it None when nothing
    # schedules them. Read it through `cron_job_name`.
    cron_job: Optional[str] = None

    # The dashboard's Run button posts ?force=true to the trigger route. For a
    # route that starts no run when there is no work (availability, news_claims),
    # so an operator's Run still runs. Not for a route whose
    # `force` means something else (cv-projection: outside the preseason window).
    force_on_run: bool = False

    def __post_init__(self):
        """Validate configuration."""
        if not self.name:
            raise ValueError("Pipeline name is required")
        if not self.target_table:
            raise ValueError("Pipeline target_table is required")

    @property
    def plan_name(self) -> Optional[str]:
        """The plan that runs this pipeline, or None."""
        return self.plan or CATEGORY_PLANS.get(self.category)

    @property
    def cron_job_name(self) -> Optional[str]:
        """The job whose runs cover this pipeline, or None."""
        return self.cron_job or CATEGORY_CRON_JOBS.get(self.category)
