"""
What our services measured, for the ops dashboard, as moxie answers it:

    POST /v1/dashboard/read/{what}      now, metrics, totals or points

moxie keeps it and does the adding up. A question is handed on with the token that moxie takes, which the browser never
sees, and the answer given back as it came: what is in either is between the page and moxie (typestry's `metrics`).
"""

from __future__ import annotations

from typing import Literal

import httpx  # noqa: TID251 this is the client: it hands the page's question to moxie
from fastapi import APIRouter, HTTPException, Request, Security
from fastapi.responses import Response

from core.dashboard_auth import signed_in
from core.settings import settings
from cv_core.logging import get_logger

router = APIRouter(prefix="/dashboard/read", tags=["measured"], dependencies=[Security(signed_in)])
log = get_logger("measured")

PATIENCE = httpx.Timeout(25.0, connect=3.0)     # moxie answers its reads one after the other, and gives up on one after 20 s


@router.post("/{what}", include_in_schema=False)
async def read(what: Literal["now", "metrics", "totals", "points"], request: Request) -> Response:
    if not settings.metrics_url or not settings.metrics_token:
        raise HTTPException(status_code=503, detail="METRICS_URL and METRICS_TOKEN are not both set on the data platform")
    headers = {"Authorization": f"Bearer {settings.metrics_token.get_secret_value()}", "Content-Type": "application/json"}
    try:
        async with httpx.AsyncClient(timeout=PATIENCE) as http:
            answer = await http.post(f"{settings.metrics_url.rstrip('/')}/v1/read/{what}", content=await request.body(), headers=headers)
    except httpx.HTTPError as exc:
        log.warning("moxie_unanswered", what=what, error=type(exc).__name__)
        raise HTTPException(status_code=502, detail="moxie, which keeps what our services measure, didn't answer") from exc
    if answer.status_code in (401, 403):    # our own token, not the person's sign-in
        raise HTTPException(status_code=502, detail="moxie refused the data platform's own token")
    return Response(answer.content, answer.status_code, media_type=answer.headers.get("content-type"))
