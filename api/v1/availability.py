"""
Availability

The API behind the dashboard's /availability page: the availability
pipeline's dark-week scorecard. For each scratch, when our verdict called him
out against when ESPN fantasy's own status flipped, and every false out.
Replayed from nba.availability_reports (services/facts/availability_scorecard.py).
Takes the dashboard's sign-in (core/dashboard_auth.py).

The page's second half is the shadow news reader's scorecard: what a decision
model read each stored news item as saying about a player's next game, against
who played, against our own text reader and against the NBA's injury report
(services/pages/news_claims_scorecard.py).

Routes:
    GET /v1/dashboard/availability              — the last `days` game dates, today's included
    GET /v1/dashboard/availability/news-claims  — the news reader's answers about those dates, graded
"""

from __future__ import annotations

from fastapi import APIRouter, Query, Security

from core.dashboard_auth import signed_in
from db.base import run_in_db_thread
from schemas.availability import AvailabilityResponse
from schemas.news_claims import NewsClaimsResponse
from services.facts.availability_scorecard import MAX_DAYS, build_scorecard
from services.pages.news_claims_scorecard import build_news_claims_scorecard

router = APIRouter(
    prefix="/dashboard/availability",
    tags=["availability"],
    dependencies=[Security(signed_in)],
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
