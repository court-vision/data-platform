"""
Website

The API behind the dashboard's /website page: visits to courtvision.dev as our own pages count them, read from the tables the
metrics proxy writes (the repo moxie). It takes the pipeline bearer token.

Routes:
    GET /v1/dashboard/website  — visitors, pages, sources, page speed, desks and the steps to a first move over a window
"""

from __future__ import annotations

from fastapi import APIRouter, Query, Security

from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from schemas.metrics import MetricsWindow
from schemas.website import WebsiteResponse
from services.website_service import build_website

router = APIRouter(
    prefix="/dashboard/website",
    tags=["website"],
    dependencies=[Security(verify_pipeline_token)],
)


@router.get("", response_model=WebsiteResponse)
async def get_website(
    window: MetricsWindow = Query("30d", description="How far back: 7d, 30d or 90d, in UTC days with today's"),
) -> WebsiteResponse:
    """
    How many people opened the website on each day, where they came from, what
    they opened, how fast it was for them (p75 of each web vital), who used the
    app and which desks, and how many took each step to a first move.
    """
    data = await run_in_db_thread(build_website, window)
    if data.available:
        message = f"{sum(day.visitors for day in data.days)} visitors in {window}, each counted once a day"
    else:
        message = "No metrics yet: the backend has not made their tables"
    return WebsiteResponse(status="success", message=message, data=data)
