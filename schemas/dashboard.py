"""
Dashboard Response Schemas

Pydantic models for the pipeline monitoring dashboard API.
"""

from datetime import date, datetime
from typing import Literal, Optional

from pydantic import Field

from schemas.common import ApiModel
from schemas.pipeline import PipelineJobInfo


class PipelineInfo(ApiModel):
    """What the registry says about one pipeline: its config, as the page shows it."""

    name: str                    # registry key, the URL segment
    display_name: str
    description: str
    category: str                # "pre_game" | "live" | "post_game" | "scheduled"
    target_table: str
    trigger_endpoint: str        # relative path to POST to trigger, e.g. "/v1/internal/pipelines/daily-player-stats"
    # The trigger route takes ?date=YYYY-MM-DD (a backfill). Most do; the live,
    # lineup-alerts and playoffs routes run for "now" only.
    accepts_date: bool
    # The Run button posts ?force=true: the route skips a cron tick with nothing
    # to do (availability, news-claims), and an operator's Run should still run.
    force_on_run: bool = False
    cron_job: Optional[str] = None            # gofer job that fires it
    depends_on: list[str] = Field(default_factory=list)
    allow_concurrent: bool = False
    espn_gated: bool = False                  # post-game: waits for ESPN's scoring period to flip
    earliest_run_time_cst: Optional[str] = None   # post-game: "HH:MM" wall-clock gate
    # pre-game: minutes before first tip, the settings default resolved; None for any other category
    pre_game_window_minutes: Optional[int] = None
    is_running: bool = False


class DashboardStatusData(ApiModel):
    """Data payload for the dashboard status endpoint."""

    pipelines: list[PipelineInfo]
    recent_jobs: list[PipelineJobInfo]


class DashboardStatusResponse(ApiModel):
    """Response for GET /v1/dashboard/status."""

    status: str
    message: str
    data: DashboardStatusData


class ServiceInfo(ApiModel):
    """One deployed service, as its own /health reports it."""

    key: str  # "data_platform" | "backend"
    name: str
    configured: bool = True  # False: no URL to ask (local dev)
    ok: bool = False
    version: Optional[str] = None  # git SHA[:7], "dev" locally
    environment: Optional[str] = None
    uptime_s: Optional[int] = None
    error: Optional[str] = None


class ServicesData(ApiModel):
    services: list[ServiceInfo]
    fetched_at: datetime


class ServicesResponse(ApiModel):
    """Response for GET /v1/dashboard/services."""

    status: str
    message: str
    data: ServicesData


class TableWriter(ApiModel):
    """A registered pipeline that writes a table."""

    name: str          # registry key
    display_name: str


class TableFreshness(ApiModel):
    """What date one table runs through, when it was last written, and the verdict."""

    table: str                              # "nba.player_game_stats"
    pipelines: list[TableWriter]            # its writers, registry order
    category: str                           # the most time-critical writer's; a side table's own cadence
    date_column: Optional[str] = None       # the business date: game_date, as_of_date, ...
    latest_date: Optional[date] = None
    write_column: Optional[str] = None      # updated_at, created_at, ...
    latest_written_at: Optional[datetime] = None
    rows_estimate: Optional[int] = None     # planner statistics, not a count
    # The game date a nightly table was expected to run through when judged.
    expected_date: Optional[date] = None
    state: Literal["fresh", "stale", "idle", "empty", "unjudged", "error"]
    error: Optional[str] = None


class FreshnessData(ApiModel):
    tables: list[TableFreshness]
    season: str
    phase: Literal["preseason", "regular", "offseason"]
    today: date                             # the ET calendar date
    # The last game date whose post-game deadline (6 AM ET next morning) has passed.
    settled_through: date
    # The regular-season game day each cadence is held to; None while nothing is due.
    post_game_due: Optional[date] = None    # last settled game day
    pre_game_due: Optional[date] = None     # last game day whose first tip-off has passed
    next_game_date: Optional[date] = None
    fetched_at: datetime


class FreshnessResponse(ApiModel):
    """Response for GET /v1/dashboard/freshness."""

    status: str
    message: str
    data: FreshnessData


class QualityCheckInfo(ApiModel):
    """A quality check as it is defined in code: what it asserts and what it guards."""

    name: str
    severity: str                # critical | warning
    group: str                   # structural | consistency | timing
    table: str                   # the table it guards, "schema.table"
    # Consistency checks: the tables `table` is held to account against.
    against: list[str]
    # Timing checks: the pipeline whose runs they watch. Otherwise the
    # registered pipelines that write `table` or a table in `against` (none
    # for a framework table): the pipelines whose output the check judges.
    pipelines: list[str]
    failure_message: str         # what a failure means
    sql: str                     # the assertion: it counts the offending rows


class QualityChecksResponse(ApiModel):
    """Response for GET /v1/dashboard/quality."""

    status: str
    message: str
    data: list[QualityCheckInfo]         # catalogue order: structural, consistency, then timing


class PlayerNamesResponse(ApiModel):
    """Response for GET /v1/dashboard/players."""

    status: str
    message: str
    data: dict[int, str]
