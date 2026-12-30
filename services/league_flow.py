"""
A fantasy league as a durable flow on Restate (Backboard row `next-infra-project`): the League object, keyed by
the league, which holds when ESPN is next asked whether it has changed.

    backend  ->  League/{league}/open       somebody has it open: asked about every few seconds until then
    backend  ->  League/{league}/refresh    a page is about to draw it, and waits: asked about now
    flows    ->  here, a look               services/league_copy.py asks, and stores what has changed

After a move the periods ahead are owed a read, a moment later (`OWED`). The desks and Dime read the copy (the
backend's services/league_reader.py). Whatever checks or sends a move still reads ESPN itself, so the two are held
against each other (services/league_copy_check.py).

Every answer says which version the copy is at (`LeagueAt`). The flows hand a new one to the live wire, and each open
page that shows the league reads it again.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Optional

from cv_core.logging import get_logger
from cv_core.resilience import CircuitBreakerError, ClientError, RetryableError
from pipelines.extractors.espn import ESPNExtractor
from schemas.flows import LeagueAt, Look, LookAnswer, Timer
from services import league_copy, league_copy_check, ops_checks

log = get_logger("league_flow")

# How soon a league is asked about again: while somebody has it open, and otherwise
OPEN_EVERY = timedelta(seconds=10)
EVERY = timedelta(minutes=15)
# After a move: a timer that fires a moment early, by our clock, is not too soon for the periods ahead
OWED = league_copy.TRAILS + timedelta(seconds=1)
# After ESPN didn't answer, while somebody has it open
UNANSWERED = timedelta(minutes=1)

_espn = ESPNExtractor()


async def look(league_id: int, req: Look) -> LookAnswer:
    """Ask ESPN whether the league has changed, and store what has."""
    now = datetime.now(timezone.utc)
    is_open = req.open_until is not None and req.open_until > now
    try:
        copied = await league_copy.refresh(league_id, _espn, since=req.asked_at)
    except league_copy.LeagueUnreadable as refused:
        # Its members have to sign in at ESPN again: asking faster changes nothing
        log.warning("league_unreadable", league_id=league_id, error=str(refused))
        ops_checks.LEAGUE_COPY.refused("ESPN takes nobody's sign-in", league=league_id)
        return _answer(str(refused), now + EVERY)
    except (RetryableError, ClientError, CircuitBreakerError) as unanswered:
        log.warning("league_unanswered", league_id=league_id, error=str(unanswered), error_type=type(unanswered).__name__)
        ops_checks.LEAGUE_COPY.refused("ESPN didn't answer", league=league_id)
        return _answer(f"ESPN didn't answer: {unanswered}", now + (UNANSWERED if is_open else EVERY))
    if copied is None:
        return _answer("no league of ours this season", None)
    did = f"version {copied.version}, changed: {', '.join(copied.changed)}" if copied.changed else "nothing has changed"
    checked = None
    if not copied.ahead_owed and not req.asked_at:
        checked, copied = await league_copy_check.when_due(league_id, copied, _espn, req.mark)
    if copied.ahead_owed:
        return _answer(f"{did}; the periods ahead are next", datetime.now(timezone.utc) + OWED, checked, copied)
    over = copied.last_period is not None and copied.period > copied.last_period
    if over and not is_open:
        return _answer(f"{did}; the season is over", None, checked, copied)
    return _answer(did, now + (OPEN_EVERY if is_open else EVERY), checked, copied)


def _answer(did: str, due_at: Optional[datetime], mark: Optional[str] = None,
            copied: Optional[league_copy.Copied] = None) -> LookAnswer:
    at = LeagueAt(league_id=copied.known.league_id, version=copied.version) if copied is not None else None
    return LookAnswer(did=did, due_at=due_at, timed=[], mark=mark, league=at)


def timers(now: datetime) -> list[Timer]:
    """When each league of ours is next asked about, going by when it last was. Blocking DB."""
    return [Timer(object="League", key=str(league), due_at=max(now, checked_at + EVERY) if checked_at else now)
            for league, checked_at in league_copy.leagues()]
