"""
Latency

The API behind the dashboard's /latency page: every route's response times in
each service that measures its own, and where the backend's time went (ESPN,
Postgres, our own code, ...). Read from our own metrics, one point per request.
Everything takes the pipeline bearer token.

Routes:
    GET /v1/dashboard/latency           — every route over a window, slowest overall first, of one service or of all
    GET /v1/dashboard/latency/route     — one route: its times over the window and its slowest requests
    GET /v1/dashboard/latency/questions — what the backend asks the features service: how often, how fast, what failed
"""

from __future__ import annotations

from fastapi import APIRouter, Query, Security

from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from schemas.latency import LatencyResponse, LatencyWindow, QuestionsResponse, RouteLatencyResponse
from services.latency_service import ALL, build_overview, build_route
from services.question_service import build_questions

router = APIRouter(
    prefix="/dashboard/latency",
    tags=["latency"],
    dependencies=[Security(verify_pipeline_token)],
)

_WINDOW = Query("24h", description="How far back: 1h, 24h, 7d or 30d")
_SERVICES = Query(ALL, max_length=40, description="The service whose requests they are, or `all` of theirs")
_SERVICE = Query("backend", max_length=40, description="The service whose route it is")

_UNAVAILABLE = "Nothing is measured yet: the backend has not created the metrics tables"


@router.get("", response_model=LatencyResponse)
async def get_latency(window: LatencyWindow = _WINDOW, service: str = _SERVICES) -> LatencyResponse:
    """
    Every route that answered in the window: its request count, 5xx count,
    p50/p95/p99, and the mean request split into where the time went. Routes
    are ordered by the time they cost the service (requests × mean). Of all
    services at once, each one's own numbers too, and what else they time.
    """
    data = await run_in_db_thread(build_overview, window, service)
    if not data.available:
        message = _UNAVAILABLE
    else:
        message = f"{data.totals.requests} requests over {len(data.routes)} routes in {window}"
    return LatencyResponse(status="success", message=message, data=data)


@router.get("/route", response_model=RouteLatencyResponse)
async def get_route_latency(
    route: str = Query(..., min_length=1, max_length=512, description="The route's path template, as the table shows it"),
    method: str = Query("GET", min_length=1, max_length=16),
    window: LatencyWindow = _WINDOW,
    service: str = _SERVICE,
) -> RouteLatencyResponse:
    """
    One route over the window: its summary, its p50/p95 and mean split per
    slice of the window (empty slices included), and its slowest requests,
    each with its own split and, when Railway has it, its trace id.
    """
    data = await run_in_db_thread(build_route, method.upper(), route, window, service)
    if not data.available:
        message = _UNAVAILABLE
    elif data.route is None:
        message = f"No {method.upper()} {route} requests in {window}"
    else:
        message = f"{data.route.requests} requests in {window}"
    return RouteLatencyResponse(status="success", message=message, data=data)


@router.get("/questions", response_model=QuestionsResponse)
async def get_questions(window: LatencyWindow = _WINDOW) -> QuestionsResponse:
    """
    What the backend asks the features service over the window: for each
    question how often it was answered, failed or wasn't asked at all, how long
    the answers took with and without the way there and back, and the newest
    failures.
    """
    data = await run_in_db_thread(build_questions, window)
    if not data.available:
        message = _UNAVAILABLE
    else:
        answered, failed = sum(q.answered for q in data.questions), sum(q.failed for q in data.questions)
        message = f"{answered} answered and {failed} failed in {window}"
    return QuestionsResponse(status="success", message=message, data=data)
