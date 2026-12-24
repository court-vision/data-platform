"""
Holding our copy of a league against ESPN, until the app reads from the copy (Backboard row `next-infra-project`,
step 3, which takes this file out): every half hour one scoring period, in turn, is read live, the way the app
reads a lineup, and each team's lineup in it has to be the one the copy tells.

One that differs is looked at again first, since the league may have changed between the two reads. If it still
differs it is logged as `league_copy_off`, an error, with what differs; otherwise as `league_copy_compared`.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from cv_core.db import league_copy as copies
from cv_core.logging import get_logger
from db.base import run_in_db_thread
from pipelines.extractors.espn import ESPNExtractor
from services import league_copy

log = get_logger("league_copy_check")

EVERY = timedelta(minutes=30)
# What the app's lineup read asks for (the backend's services/lineup_read_service.py)
LIVE_VIEWS = ("mTeam", "mRoster", "mSettings")
# The period the league is in and the six after it, in turn
PERIODS = 7
SAID = 10       # differences written out in the log

# What the app reads of a player on a roster
FACTS = ("fullName", "defaultPositionId", "eligibleSlots", "injured", "injuryStatus", "proTeamId")


async def when_due(league_id: int, copied: league_copy.Copied, espn: ESPNExtractor, mark: Optional[str]) -> Optional[str]:
    """Compare the league if half an hour has gone by since the time in `mark`. The mark from here on, or None
    when it stands. Never raises: whatever became of the check, the copy is as good as it was."""
    now = datetime.now(timezone.utc)
    if mark is not None and now - datetime.fromisoformat(mark) < EVERY:
        return None
    try:
        await _compare(league_id, copied, copied.period + int(now.timestamp() // EVERY.total_seconds()) % PERIODS, espn)
    except Exception as failed:
        log.warning("league_copy_not_compared", league_id=league_id, error=str(failed)[:300],
                    error_type=type(failed).__name__)
    return now.isoformat()


async def _compare(league_id: int, copied: league_copy.Copied, period: int, espn: ESPNExtractor) -> None:
    known, member = copied.known, copied.read_as
    found: list[dict] = []
    for again in (False, True):
        live = await asyncio.to_thread(
            espn.get_league, known.espn_id, member.espn_s2, member.swid, known.season, LIVE_VIEWS, period)
        if again:
            await league_copy.refresh(league_id, espn)
        copy = await run_in_db_thread(copies.read, league_id, period)
        if copy is None:
            log.info("league_copy_not_kept", league_id=league_id, period=period)
            return
        found = differences(live, copy.answer)
        if not found:
            log.info("league_copy_compared", league_id=league_id, period=period, version=copy.version,
                     teams=len(live.get("teams") or []), settled=again)
            return
    log.error("league_copy_off", league_id=league_id, period=period, count=len(found), first=found[:SAID])


def differences(live: dict, copy: dict) -> list[dict[str, Any]]:
    """Each player whose place or facts are not the same in the two answers, and each team's name that isn't."""
    ours, theirs = _seen(copy), _seen(live)
    return [{"what": what, "live": theirs.get(what), "copy": ours.get(what)}
            for what in sorted(ours.keys() | theirs.keys()) if ours.get(what) != theirs.get(what)]


def _seen(answer: dict) -> dict[str, Any]:
    seen: dict[str, Any] = {}
    for team in answer.get("teams") or []:
        seen[f"team {team['id']}"] = team.get("name")
        for entry in (team.get("roster") or {}).get("entries") or []:
            pool = entry["playerPoolEntry"]
            seen[f"team {team['id']} player {entry['playerId']}"] = [
                entry.get("lineupSlotId"), bool(pool.get("lineupLocked")), *(pool["player"].get(fact) for fact in FACTS)]
    return seen
