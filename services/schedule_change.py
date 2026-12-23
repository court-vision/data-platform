"""
A change to the NBA's schedule (a game added, dropped or moved to another day or time), however it was stored,
and what follows from one: the pricing engine is poked, and what is timed by a tip-off is looked at again.

nba.games has no column that says when a game moved, and three things write it: the weekly read of the whole
schedule (the schedule source), a night's own game-schedule run, and the postseason's box scores. So each
keeps a mark, "<day> <digest>": how every game from that day on read when it was last looked at. The same
days read again say whether any of them has moved since, whatever day it is by then.

A run that may move a game has to have its mark kept before it writes: taken after a run whose answer was lost,
it would say that nothing had moved. The comparison and the next mark are one read, so a change stored beside
them is in both or in neither.

Blocking DB, all of it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Optional

from cv_core.logging import get_logger
from cv_core.nba_calendar import fantasy_day
from db.base import db
from schemas.flows import Timer
from services import flow_timers

log = get_logger("schedule_change")

# What a schedule is: when each game is, and between whom. (Its score and status move all night.)
DIGEST = """md5(COALESCE(string_agg(
    concat_ws('|', game_id, game_date, home_team_id, away_team_id, start_time_et), ',' ORDER BY game_id)
    FILTER (WHERE game_date >= %s), ''))"""
DIGESTS_SQL = f"SELECT {DIGEST}, {DIGEST} FROM nba.games WHERE game_date >= LEAST(%s, %s)"
# Every team Dime is switched on for (services/ai/checkins.py in the backend: unpaused, and still its owner's)
DIME_TEAMS_SQL = """
    SELECT a.team_id FROM usr.autopilot a
    JOIN usr.teams t ON t.team_id = a.team_id AND t.user_id = a.user_id
    WHERE a.paused_at IS NULL ORDER BY a.team_id
"""


@dataclass(frozen=True)
class Reading:
    """The schedule read against a mark: whether a game has moved since, and the mark to keep now."""

    moved: bool
    mark: str


def mark(now: datetime) -> str:
    """How the games from today on read now."""
    return read(None, now).mark


def read(since: Optional[str], now: datetime) -> Reading:
    """The schedule as it is, against how it was at a mark. A mark that says nothing counts as moved."""
    today = fantasy_day(now)
    day, digest = _parts(since) or (today, None)
    then, ahead = db.execute_sql(DIGESTS_SQL, (day, today, day, today)).fetchone()
    return Reading(moved=then != digest, mark=f"{today.isoformat()} {ahead}")


def _parts(since: Optional[str]) -> Optional[tuple[date, str]]:
    if since is None:
        return None
    try:
        day, digest = since.split()
        return date.fromisoformat(day), digest
    except ValueError:
        log.error("schedule_mark_unreadable", mark=since[:200])
        return None


def follows(now: datetime) -> list[Timer]:
    """The times that rest on the schedule: the day's turn, tonight's fallback look, the next pre-game look,
    and the check-ins of every team Dime runs, whose next one only the backend can tell."""
    teams = [Timer(object="Team", key=str(team), due_at=now) for (team,) in db.execute_sql(DIME_TEAMS_SQL).fetchall()]
    return [*flow_timers.on_the_schedule(now), *teams]
