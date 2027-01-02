"""
What the ops dashboard's buttons set off, and nothing else:

    POST /v1/dashboard/pipelines/{name}/run     one pipeline, now (?date= for a backfill, ?force=true past its own gate)
    POST /v1/dashboard/nights/{night}/run       every post-game pipeline again for a past night, by the durable flows
    POST /v1/dashboard/quality/run              every data check
    POST /v1/dashboard/engine/reprice           have the pricing engine read its tables again

The work is the private server's (main.py), which has the routes for it. These hand the request on with the pipeline
token, which the browser never sees, and give back what it answered. A pipeline's run is answered when it is over, and a
night's as soon as the flows have it.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Optional

import httpx  # noqa: TID251 hands a button on to the private app
from fastapi import APIRouter, HTTPException, Query, Security
from fastapi.responses import Response

from api.v1.dashboard import trigger_endpoint
from core.dashboard_auth import signed_in
from core.settings import settings
from cv_core.logging import get_correlation_id, get_logger
from pipelines import PIPELINE_REGISTRY
from schemas.common import BaseResponse
from schemas.pipeline import PipelineResponse
from schemas.quality import DataQualityRunResponse

router = APIRouter(prefix="/dashboard", tags=["dashboard"], dependencies=[Security(signed_in)])
log = get_logger("by_hand")

# No limit on the answer: a backfill may take an hour, and the private server stops a run at the pipeline's own limit
PATIENCE = httpx.Timeout(10.0, read=None)


async def _private(path: str, params: Optional[dict[str, Any]] = None) -> Response:
    """POST `path` on the private server, and its answer as it came."""
    url = httpx.URL(settings.private_health_url or "").copy_with(path=path)
    headers = {"Authorization": f"Bearer {settings.pipeline_api_token.get_secret_value()}"}
    if asked_as := get_correlation_id():
        headers["X-Correlation-ID"] = asked_as
    try:
        async with httpx.AsyncClient(timeout=PATIENCE) as http:
            answer = await http.post(url, params=params or {}, headers=headers)
    except httpx.HTTPError as exc:
        log.warning("private_server_unanswered", path=path, error=type(exc).__name__)
        raise HTTPException(status_code=502, detail="The pipeline server didn't answer. The Data page shows whether it ran.") from exc
    if answer.status_code in (401, 403):    # our own token, not the person's sign-in
        raise HTTPException(status_code=502, detail="The pipeline server refused the data platform's own token")
    return Response(answer.content, answer.status_code, media_type=answer.headers.get("content-type"))


@router.post("/pipelines/{name}/run", response_model=PipelineResponse)
async def run_one(name: str, backfill: Optional[date] = Query(default=None, alias="date"), force: bool = False) -> Any:
    known = PIPELINE_REGISTRY.get(name)
    path = trigger_endpoint(known.config) if known else ""
    if known is None or not path:
        raise HTTPException(status_code=404, detail=f"There is no pipeline {name} to run")
    params: dict[str, Any] = {"date": backfill.isoformat()} if backfill else {}
    if force:
        params["force"] = "true"
    return await _private(path, params)


@router.post("/nights/{night}/run", response_model=PipelineResponse)
async def run_night(night: date) -> Any:
    return await _private("/v1/internal/pipelines/post-game", {"date": night.isoformat()})


@router.post("/quality/run", response_model=DataQualityRunResponse)
async def run_quality_checks() -> Any:
    return await _private("/v1/internal/quality/run", {"triggered_by": "dashboard"})


@router.post("/engine/reprice", response_model=BaseResponse)
async def reprice() -> Any:
    return await _private("/v1/internal/engine/reprice")
