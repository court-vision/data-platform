"""
Metrics

The API behind the dashboard's /metrics page: what every service measures about itself, how it went, and the alerts it
opened. Read from the tables the metrics proxy writes (the repo moxie). Everything takes the pipeline bearer token.

Routes:
    GET /v1/dashboard/metrics      — every metric over a window, and the alerts that were open in it
    GET /v1/dashboard/metrics/one  — one metric: by day, by subject, why it went wrong, and its latest points
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Query, Security

from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from schemas.metrics import MetricResponse, MetricsResponse, MetricsWindow, Outcome
from services.metrics_service import build_metric, build_overview

router = APIRouter(
    prefix="/dashboard/metrics",
    tags=["metrics"],
    dependencies=[Security(verify_pipeline_token)],
)

_WINDOW = Query("30d", description="How far back: 7d, 30d or 90d, in UTC days with today's")
_NONE_YET = "No metrics yet: the backend has not made their tables"


@router.get("", response_model=MetricsResponse)
async def get_metrics(window: MetricsWindow = _WINDOW) -> MetricsResponse:
    """
    Every metric that a service has declared: how many of its points were ok,
    refused and failed, by day, and its p50 and p95; and the alerts that are
    open or were closed in the window.
    """
    data = await run_in_db_thread(build_overview, window)
    if not data.available:
        message = _NONE_YET
    else:
        still_open = sum(1 for alert in data.alerts if alert.closed_at is None)
        message = f"{len(data.metrics)} metrics, {still_open} open alerts"
    return MetricsResponse(status="success", message=message, data=data)


@router.get("/one", response_model=MetricResponse)
async def get_metric(
    service: str = Query(..., min_length=1, max_length=64),
    name: str = Query(..., min_length=1, max_length=64),
    window: MetricsWindow = _WINDOW,
    outcome: Optional[Outcome] = Query(None, description="Only the latest points that ended this way"),
) -> MetricResponse:
    """
    One metric over the window: its days (empty ones included), each of its
    subjects, the reasons its points were refused or failed, its alerts, and
    its latest points.
    """
    data = await run_in_db_thread(build_metric, service, name, window, outcome)
    if not data.available:
        message = _NONE_YET
    elif data.metric is None:
        message = f"{service} has no metric {name}"
    else:
        message = f"{data.metric.ok + data.metric.refused + data.metric.failed} points in {window}"
    return MetricResponse(status="success", message=message, data=data)
