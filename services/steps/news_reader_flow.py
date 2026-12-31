"""
The news reader as a durable flow on Restate (Backboard row `restate-flows`): what one look does.

A look runs the reader once (pipelines/news_claims.py: a decision model is asked what new injury and lineup
items say about each player's next game). The news source gives it its time when it has stored an item the
reader reads (services/steps/source_flow.py). A run can leave work: its cap, its time budget, a request that
failed, a claim it couldn't write. Then the look answers with the time of the next one: soon when this one
got something done, later when it got nothing done (a provider down, an item it can't ask about), so it
never spins.

A claim it is sure of moves a verdict. The availability source is what passes a verdict on, so it is timed
now when one did.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional

from cv_core.logging import get_logger
from db.base import db, run_in_db_thread
from pipelines import run_pipeline
from pipelines.news_claims import held_until, idle_reason
from schemas.common import ApiStatus
from schemas.flows import Look, LookAnswer, Timer

log = get_logger("news_reader_flow")

FOLLOW_UP = timedelta(minutes=5)
FOLLOW_UP_STUCK = timedelta(minutes=30)
# A run whose lock another holds (one started by hand) is left that long
LOCK_WAIT = timedelta(minutes=2)

MOVED_SQL = "SELECT EXISTS (SELECT 1 FROM nba.player_availability WHERE moved_at > %(at)s OR news_at > %(at)s)"


async def look(req: Look) -> LookAnswer:
    """Run the reader if it has anything to ask or to write."""
    now = datetime.now(timezone.utc)
    idle = await run_in_db_thread(idle_reason, now)
    if idle is not None:
        return LookAnswer(did=f"nothing to ask ({idle})", due_at=held_until(now), timed=[])

    began = await run_in_db_thread(_clock)
    wait = FOLLOW_UP_STUCK
    try:
        result = await run_pipeline("news_claims")
        did = f"news_claims: {result.status}, {result.records_processed or 0} read"
        if result.status == ApiStatus.SKIPPED:
            wait = LOCK_WAIT
        elif result.records_processed:
            wait = FOLLOW_UP
    except Exception as e:
        log.error("news_reader_error", error=str(e)[:300])
        did = "news_claims: error"

    moved = await run_in_db_thread(_moved_since, began)
    return LookAnswer(did=did, due_at=await _next(wait),
                      timed=[Timer(object="Source", key="availability", due_at=datetime.now(timezone.utc))] if moved else [])


async def _next(wait: timedelta) -> Optional[datetime]:
    """When the reader looks again: after the wait while work is left, once the hold is over when the provider
    has refused the account, and otherwise not until the news source finds it something."""
    now = datetime.now(timezone.utc)
    if await run_in_db_thread(idle_reason, now) is None:
        return now + wait
    return held_until(now)


def _clock() -> datetime:
    """The database's clock, which the times on a verdict are read from. Blocking DB."""
    return db.execute_sql("SELECT clock_timestamp()").fetchone()[0]


def _moved_since(at: datetime) -> bool:
    return bool(db.execute_sql(MOVED_SQL, {"at": at}).fetchone()[0])
