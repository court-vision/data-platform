"""
Holding our copy of a league against ESPN, until everything in the app reads from the copy (Backboard row
`next-infra-project`, step 3, which then takes this file out): every half hour one scoring period, in turn, is read
live, the way the app reads a lineup, and each team's lineup in it has to be the one the copy tells. So do the free
agents, read again without their fingerprint.

One that differs is looked at again first, since the league may have changed between the two reads. If it still
differs it is logged as `league_copy_off`, an error, with what differs, and the check `league.copy` fails; otherwise
it is logged as `league_copy_compared`. A turn that could compare nothing says that too, as an ordinary no: the check
alerts when it hears nothing at all.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from cv_core.db import league_copy as copies
from cv_core.logging import get_logger
from db.base import run_in_db_thread
from sources.espn import ESPNExtractor
from services.facts import league_copy
from services.checks import ops_checks

log = get_logger("league_copy_check")

EVERY = timedelta(minutes=30)
# What the app's lineup read asks for (the backend's services/lineup_read_service.py)
LIVE_VIEWS = ("mTeam", "mRoster", "mSettings")
# The period the league is in and the six after it, in turn
PERIODS = 7
SAID = 10       # differences written out in the log

# What the app reads of a player on a roster
FACTS = ("fullName", "defaultPositionId", "eligibleSlots", "injured", "injuryStatus", "proTeamId")


async def when_due(league_id: int, copied: league_copy.Copied, espn: ESPNExtractor,
                   mark: Optional[str]) -> tuple[Optional[str], league_copy.Copied]:
    """Compare the league if half an hour has gone by since the time in `mark`. The mark from here on, or None
    when it stands, and what the copy was last: the check may have looked again. Never raises: whatever became of the
    check, the copy is as good as it was."""
    now = datetime.now(timezone.utc)
    if mark is not None and now - datetime.fromisoformat(mark) < EVERY:
        return None, copied
    try:
        copied = await _compare(league_id, copied, copied.period + int(now.timestamp() // EVERY.total_seconds()) % PERIODS, espn)
    except Exception as failed:
        log.warning("league_copy_not_compared", league_id=league_id, error=str(failed)[:300],
                    error_type=type(failed).__name__)
        ops_checks.LEAGUE_COPY.refused("the comparison didn't come through", league=league_id)
    return now.isoformat(), copied


async def _compare(league_id: int, copied: league_copy.Copied, period: int,
                   espn: ESPNExtractor) -> league_copy.Copied:
    known, member = copied.known, copied.read_as
    found: list[dict] = []
    for again in (False, True):
        live = await asyncio.to_thread(
            espn.get_league, known.espn_id, member.espn_s2, member.swid, known.season, LIVE_VIEWS, period)
        listed = await asyncio.to_thread(
            espn.ask_league, known.espn_id, member.espn_s2, member.swid, known.season, league_copy.FREE_AGENT_VIEWS,
            league_copy.FREE_AGENT_PERIOD, headers=league_copy.FREE_AGENTS_ALONE)
        if again:
            copied = await league_copy.refresh(league_id, espn) or copied
            if copied.ahead_owed:       # a move, just now: there is nothing to hold it against yet
                ops_checks.LEAGUE_COPY.refused("the league has just moved", league=league_id)
                return copied
        copy = await run_in_db_thread(copies.read, league_id, period)
        if copy is None:
            log.info("league_copy_not_kept", league_id=league_id, period=period)
            ops_checks.LEAGUE_COPY.refused("the copy has no such day", league=league_id)
            return copied
        found = differences(live, copy.answer) + free_differences(
            league_copy.free_agents(listed.payload or {}), copy.free_agents or [])
        if not found:
            log.info("league_copy_compared", league_id=league_id, period=period, copy_version=copy.version,
                     teams=len(live.get("teams") or []), free_agents=len(copy.free_agents or []), settled=again)
            ops_checks.LEAGUE_COPY.ok(league=league_id)
            return copied
    log.error("league_copy_off", league_id=league_id, period=period, count=len(found), first=found[:SAID])
    ops_checks.LEAGUE_COPY.failed(f"{len(found)} differences in period {period}", league=league_id)
    return copied


def differences(live: dict, copy: dict) -> list[dict[str, Any]]:
    """Each player whose place or facts are not the same in the two answers, and each team's name that isn't."""
    ours, theirs = _seen(copy), _seen(live)
    return [{"what": what, "live": theirs.get(what), "copy": ours.get(what)}
            for what in sorted(ours.keys() | theirs.keys()) if ours.get(what) != theirs.get(what)]


def free_differences(live: list[dict], copy: list[dict]) -> list[dict[str, Any]]:
    """Each free agent who is in only one of the two lists, or isn't the same in both. Their order is ESPN's count of
    owners, which nothing here goes by."""
    ours, theirs = {p["id"]: p for p in copy}, {p["id"]: p for p in live}
    return [{"what": f"free agent {player}", "live": theirs.get(player), "copy": ours.get(player)}
            for player in sorted(ours.keys() | theirs.keys()) if ours.get(player) != theirs.get(player)]


def _seen(answer: dict) -> dict[str, Any]:
    seen: dict[str, Any] = {}
    for team in answer.get("teams") or []:
        seen[f"team {team['id']}"] = team.get("name")
        for entry in (team.get("roster") or {}).get("entries") or []:
            pool = entry["playerPoolEntry"]
            seen[f"team {team['id']} player {entry['playerId']}"] = [
                entry.get("lineupSlotId"), bool(pool.get("lineupLocked")), *(pool["player"].get(fact) for fact in FACTS)]
    return seen
