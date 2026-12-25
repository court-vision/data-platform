"""
The history of gofer's job runs: what it reports after each one, and what the dashboard reads back.

The report (`JobReport`) is part of this service's contract, like schemas/live_stats.py, whose rules on
changing a message hold here: gofer sends the type that the type registry (court-vision/typestry) generates
from it. The rest is the dashboard's.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal, Optional

from pydantic import Field

from cv_core.flows import Words
from schemas.common import ApiModel
from schemas.live_stats import Message

type JobResult = Annotated[
    Literal["success", "failure"],
    Field(description="How a job's run ended."),
    Words({
        "success": "the call was answered and the endpoint did its work",
        "failure": "it was refused, never answered, or answered that it failed: enough of these in a row alert",
    }),
]


class JobReport(Message):
    """One run of a job of gofer's: which, when, and how it ended. The dashboard's timeline shows it, and a job's
    failures in a row send an alert."""

    job_name: str
    """the job's name in gofer (live-stats, post-game), which the timeline and the alert thresholds go by"""
    triggered_at: datetime
    """when the call was made"""
    completed_at: datetime
    """when it was over, tries again included"""
    duration_ms: int
    result: JobResult
    http_status: Optional[int] = None
    """of the last answer. Left out when nothing answered"""
    attempts: int
    """how many times it was tried"""
    error_message: Optional[str] = None
    """what went wrong. Left out when nothing did"""
    response_snippet: Optional[str] = None
    """the start of the answer. Left out when it was empty"""


class JobReportKept(Message):
    """The report was stored."""

    status: Literal["ok"]


class CronJobRunEntry(ApiModel):
    """A single cron job run record returned by the API."""

    id: str
    job_name: str
    triggered_at: datetime
    completed_at: datetime
    duration_ms: int
    duration_seconds: float
    result: str
    http_status: Optional[int] = None
    attempts: int
    error_message: Optional[str] = None
    response_snippet: Optional[str] = None
