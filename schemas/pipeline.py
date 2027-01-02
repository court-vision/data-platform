from datetime import datetime

from pydantic import BaseModel, ConfigDict
from typing import Optional

from .common import ApiStatus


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
