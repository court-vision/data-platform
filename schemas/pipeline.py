from datetime import datetime

from pydantic import BaseModel, ConfigDict
from typing import Optional

from core.job_manager import JobStatus, PipelineJobResult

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
    waiting: bool = False      # an error that is none: its source doesn't have it yet
    until: Optional[datetime] = None    # when its source has it, or has more than the run found, if that is known
    done: bool = True  # Loop completion signal for gofer loop mode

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
