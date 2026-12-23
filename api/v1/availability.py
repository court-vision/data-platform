"""
Availability

The API behind the dashboard's /availability page: the availability
pipeline's dark-week scorecard. For each scratch, when our verdict called him
out against when ESPN fantasy's own status flipped, and every false out.
Replayed from nba.availability_reports (services/availability_scorecard.py).
Takes the pipeline bearer token.

The page's second half is the shadow news reader's scorecard: what a decision
model read each stored news item as saying about a player's next game, against
who played, against our own text reader and against the NBA's injury report
(services/news_claims_scorecard.py).

Below it, the chance by status (pricing engine step 8a, shadow): how often a
player given each injury status went on to play, fitted and checked on held-out
dates against the fixed table every price is capped by
(services/status_chances.py). Read by no price.

Routes:
    GET /v1/dashboard/availability              — the last `days` game dates, today's included
    GET /v1/dashboard/availability/news-claims  — the news reader's answers about those dates, graded
    GET /v1/dashboard/availability/status-chances — how often each status played, against the fixed table
"""

from __future__ import annotations

from fastapi import APIRouter, Query, Security

from cv_core.pipeline_auth import verify_pipeline_token
from db.base import run_in_db_thread
from schemas.availability import AvailabilityResponse
from schemas.news_claims import NewsClaimsResponse
from schemas.status_chances import StatusChancesResponse
from services import status_chances
from services.availability_scorecard import MAX_DAYS, build_scorecard
from services.news_claims_scorecard import build_news_claims_scorecard

router = APIRouter(
    prefix="/dashboard/availability",
    tags=["availability"],
    dependencies=[Security(verify_pipeline_token)],
)


def _count(n: int, one: str, many: str = "") -> str:
    return f"{n} {one if n == 1 else many or one + 's'}"


@router.get("", response_model=AvailabilityResponse)
async def get_availability(
    days: int = Query(7, ge=1, le=MAX_DAYS, description="Game dates to score, today's included"),
) -> AvailabilityResponse:
    """
    Each scratch on the covered dates: whether our verdict or ESPN fantasy said
    out first, and by how many minutes; every player out at his tip who was
    active in the box score; and the summary the dark-week gate is read from.
    """
    data = await run_in_db_thread(build_scorecard, days)
    covered = sum(1 for day in data.dates if day.covered)
    if not data.available:
        message = f"No availability reports in the last {_count(days, 'day')}"
    else:
        s = data.summary
        message = (
            f"{_count(s.races, 'scratch', 'scratches')} raced and {_count(s.false_outs, 'false out')} "
            f"over {_count(covered, 'covered date')}"
        )
    return AvailabilityResponse(status="success", message=message, data=data)


@router.get("/news-claims", response_model=NewsClaimsResponse)
async def get_news_claims(
    days: int = Query(7, ge=1, le=MAX_DAYS, description="Game dates to score, today's included"),
) -> NewsClaimsResponse:
    """
    The shadow news reader, graded: each stored reading of a news item about a
    player's next game, with what our own text reader made of the same words,
    whether he played, and when the NBA's injury report first said the same.
    Read by no verdict; this is what its floors are set from.
    """
    data = await run_in_db_thread(build_news_claims_scorecard, days)
    if not data.available:
        message = f"No news readings about the last {_count(days, 'day')}"
    else:
        s = data.summary
        message = (
            f"{_count(s.claims, 'claim')} in {_count(s.readings, 'reading')}: "
            f"{s.jev.right} right and {s.jev.wrong} wrong so far"
        )
    return NewsClaimsResponse(status="success", message=message, data=data)


@router.get("/status-chances", response_model=StatusChancesResponse)
async def get_status_chances(
    days: int = Query(60, ge=1, le=status_chances.MAX_DAYS, description="Game dates to fit on, today's included"),
) -> StatusChancesResponse:
    """
    For each injury status, at 10 AM ET and at the tip: how many graded players
    had it, how many of them played, the fitted chance, and the fixed table's
    cap; then both tables scored on the later third of the dates after a fit on
    the earlier two thirds. Shadow: no price reads it.
    """
    data = await run_in_db_thread(status_chances.build_status_chances, days)
    if not data.available:
        message = f"No graded players in the last {_count(days, 'day')}"
    elif any(read.check.test_since is None for read in data.reads):
        message = f"Fitted on {_count(data.dates, 'date')}: not enough dates yet to hold any out"
    else:
        verdict = "beats" if data.gate_met else "does not beat"
        message = f"Fitted on {_count(data.dates, 'date')}: the fitted table {verdict} the fixed one on held-out dates"
    return StatusChancesResponse(status="success", message=message, data=data)
