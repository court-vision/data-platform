from pydantic import BaseModel, ConfigDict
from typing import Optional
from enum import Enum

from .common import ApiModel, ApiStatus


class PipelineResult(BaseModel):
    """Result of a single pipeline execution"""

    status: ApiStatus
    message: str
    started_at: str
    completed_at: Optional[str] = None
    duration_seconds: Optional[float] = None
    records_processed: Optional[int] = None
    records_failed: int = 0    # items the pipeline gave up on (ctx.increment_failed)
    records_skipped: int = 0   # items intentionally not processed (ctx.increment_skipped)
    partial: bool = False      # success with records_failed > 0
    error: Optional[str] = None
    done: bool = True  # Loop completion signal for cron-runner loop mode

    model_config = ConfigDict(use_enum_values=True)


class PipelineResponse(BaseModel):
    """Response for a single pipeline trigger"""

    status: ApiStatus
    message: str
    data: Optional[PipelineResult] = None

    model_config = ConfigDict(use_enum_values=True)


class AllPipelinesResponse(BaseModel):
    """Response for triggering all pipelines"""

    status: ApiStatus
    message: str
    data: Optional[dict[str, PipelineResult]] = None

    model_config = ConfigDict(use_enum_values=True)


# ---------------------- Job-based Pipeline Responses ---------------------- #


class JobStatus(str, Enum):
    """Status of a pipeline job."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class PipelineJobInfo(ApiModel):
    """Summary info for a pipeline job."""

    job_id: str
    status: JobStatus
    created_at: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    duration_seconds: Optional[float] = None
    pipelines_total: int = 0
    pipelines_completed: int = 0
    pipelines_failed: int = 0
    current_pipeline: Optional[str] = None

    model_config = ConfigDict(use_enum_values=True)


class PipelineJobResult(BaseModel):
    """Result of a single pipeline within a job."""

    pipeline_name: str
    status: str
    message: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    duration_seconds: Optional[float] = None
    records_processed: Optional[int] = None
    error: Optional[str] = None


class PipelineJobDetail(PipelineJobInfo):
    """Full details of a pipeline job including results."""

    results: dict[str, PipelineJobResult] = {}
    error: Optional[str] = None


class JobCreatedResponse(BaseModel):
    """Response when a job is created (fire-and-forget)."""

    status: ApiStatus
    message: str
    data: PipelineJobInfo

    model_config = ConfigDict(use_enum_values=True)


class JobStatusResponse(BaseModel):
    """Response for job status queries."""

    status: ApiStatus
    message: str
    data: PipelineJobDetail

    model_config = ConfigDict(use_enum_values=True)


class JobListResponse(BaseModel):
    """Response for listing jobs."""

    status: ApiStatus
    message: str
    data: list[PipelineJobInfo]

    model_config = ConfigDict(use_enum_values=True)


class LiveSheetLine(BaseModel):
    """One player's line as the run left it: the fields of the backend's
    GET /v1/live/players/today (LivePlayerItem)."""

    player_id: int
    espn_id: Optional[int] = None
    player_name: str
    game_id: str
    game_date: str
    game_status: int
    period: Optional[int] = None
    game_clock: Optional[str] = None
    fpts: int
    pts: int
    reb: int
    ast: int
    stl: int
    blk: int
    tov: int
    min: int
    fgm: int
    fga: int
    fg3m: int
    fg3a: int
    ftm: int
    fta: int
    last_updated: Optional[str] = None  # UTC, no offset


class LiveSheetGame(BaseModel):
    """A game's newest score snapshot (nba.live_game_score_snapshots)."""

    game_id: str
    home_team: str
    away_team: str
    home_score: int
    away_score: int
    period: Optional[int] = None
    game_clock: Optional[str] = None
    game_status: int  # 1=scheduled, 2=in_progress, 3=final
    captured_at: Optional[str] = None  # UTC, no offset


class LiveSheet(BaseModel):
    """The night as a live run left it, for the live wire (services/live_sheet.py)."""

    game_date: str
    written_at: Optional[str] = None  # the newest stamp on the sheet, UTC, no offset
    games: list[LiveSheetGame]
    lines: list[LiveSheetLine]


class LiveStatsData(BaseModel):
    """Data payload for the live stats trigger endpoint."""

    pipeline_name: str
    status: str
    records_processed: int = 0
    games_total: int = 0
    all_games_complete: bool = False
    done: bool = False  # Generic loop completion signal read by cron-runner loop mode
    duration_seconds: Optional[float] = None
    # No game is on: the endpoint answered from its gate (no games today, before
    # the window opens 15 min ahead of the first tip, or every game final and
    # stored) and read nothing. cron-runner then asks every 15 s instead of
    # every 5, so only game time is polled at the short tick. A run that read
    # box scores, or lost the run lock to one that is reading them, is not quiet.
    quiet: bool = False
    # The night as this run left it, when a run happened (not on a skip):
    # cron-runner hands it to the live wire, which streams it to open screens.
    sheet: Optional[LiveSheet] = None


class LiveStatsResponse(BaseModel):
    """Response for the live stats trigger endpoint.

    The done field signals the cron-runner loop mode to exit.
    """

    status: ApiStatus
    message: str
    data: LiveStatsData

    model_config = ConfigDict(use_enum_values=True)
