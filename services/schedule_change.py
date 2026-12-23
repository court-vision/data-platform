"""
A change to the NBA's schedule (a game added, dropped or moved to another day or time), however it was stored,
and what follows from one: the pricing engine is poked, and what is timed by a tip-off is looked at again.

nba.games has no column that says when a game moved, and three things write it: the weekly read of the whole
schedule (the schedule source), a night's own game-schedule run, and the postseason's box scores. So each
keeps a mark, "<day> <digest>": how every game from that day on read when it was last looked at. The same
days read again say whether any of them has moved since, whatever day it is by then.

Blocking DB, all of it.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Optional

from core.logging import get_logger
from core.nba_calendar import fantasy_day
from db.base import db
from schemas.flows import Timer
from services import flow_timers

log = get_logger("schedule_change")

# What a schedule is: when each game is, and between whom. (Its score and status move all night.)
DIGEST_SQL = """
    SELECT md5(COALESCE(string_agg(
               concat_ws('|', game_id, game_date, home_team_id, away_team_id, start_time_et), ',' ORDER BY game_id), ''))
    FROM nba.games WHERE game_date >= %s
"""
# Every team Dime is switched on for (services/ai/checkins.py in the backend: unpaused, and still its owner's)
DIME_TEAMS_SQL = """
    SELECT a.team_id FROM usr.autopilot a
    JOIN usr.teams t ON t.team_id = a.team_id AND t.user_id = a.user_id
    WHERE a.paused_at IS NULL ORDER BY a.team_id
"""


def mark(now: datetime) -> str:
    """How the games from today on read now."""
    day = fantasy_day(now)
    return f"{day.isoformat()} {_digest(day)}"


def moved(since: Optional[str]) -> bool:
    """Whether a game has moved since a mark was made. True for one that says nothing."""
    try:
        day, digest = (since or "").split()
        return _digest(date.fromisoformat(day)) != digest
    except ValueError:
        if since:
            log.error("schedule_mark_unreadable", mark=since[:200])
        return True


def follows(now: datetime) -> list[Timer]:
    """The times that rest on the schedule: the day's turn, tonight's fallback look, the next pre-game look,
    and the check-ins of every team Dime runs, whose next one only the backend can tell."""
    teams = [Timer(object="Team", key=str(team), due_at=now) for (team,) in db.execute_sql(DIME_TEAMS_SQL).fetchall()]
    return [*flow_timers.on_the_schedule(now), *teams]


def _digest(since: date) -> str:
    return db.execute_sql(DIGEST_SQL, (since,)).fetchone()[0]
