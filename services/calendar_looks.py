"""
The jobs that run in one stretch of the calendar set their own next look (backend migration 0075).

Until 2026-12-18 gofer called preseason-market and playoffs on daily clocks all year, and each
did nothing outside its stretch (James, 2026-12-13: "there should be no concept of a no-op event").
Now each route answers a due event of its own and, whatever it ran, writes when it is next due:

    preseason_market.due {}  11:00 UTC (7 AM EDT) each day of the Aug 15 - Oct 31 draft-prep
                             window (pipelines/gates.preseason_market_window); after Oct 31,
                             the next Aug 15.
    playoffs.due {}          06:00 UTC (2 AM EDT, after the night's last game) each morning whose
                             NBA night is in the postseason that follows this season's last
                             regular-season night (pipelines/game_history.postseason_window);
                             before it, its first morning; with no regular season stored, or past
                             the postseason, again in 30 days (the next season's schedule is read
                             over the summer, and the season setting moves with it).

ops.emit_due keeps one unhandled due time per kind and keys, the newest, so a look written twice
(a by-hand run, a redeploy) is one look. The backend's migration set both due once, at its deploy.

The other two jobs of the durable flows' calendar (services/calendar_flow.py) come round in New York time:

    day-turn                 3:05 AM ET, five minutes after the fantasy day turns, while a game is still to
                             come; with none on the schedule, again in 30 days.
    data-quality             7:00 AM ET every day.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from typing import Optional

from core.eastern import next_et
from cv_core.nba_calendar import nba_date_et
from pipelines.game_history import postseason_window
from pipelines.gates import PRESEASON_MARKET_OPENS, preseason_market_window

PRESEASON_MARKET_DUE = "preseason_market.due"
PLAYOFFS_DUE = "playoffs.due"

# The preseason snapshot's time, after player-profiles' own clock (10:55 UTC) has read the day's rosters
PRESEASON_LOOK_AT = time(11, 0)
# The postseason's look, after the night's last game
PLAYOFFS_LOOK_AT = time(6, 0)
# After the fantasy day's turn at 3 AM ET, and before the morning's rankings
DAY_TURN_AT_ET = time(3, 5)
# The morning check: last night's tables are due by then
QUALITY_AT_ET = time(7, 0)
# How long a look outside any season it can see waits before it looks again
OUT_OF_SEASON_LOOK = timedelta(days=30)


def _next(now: datetime, at: time) -> datetime:
    """The first `at` (UTC) after `now`."""
    utc = now.astimezone(timezone.utc)
    candidate = datetime.combine(utc.date(), at, tzinfo=timezone.utc)
    return candidate if candidate > utc else candidate + timedelta(days=1)


def next_preseason_look(now: datetime) -> datetime:
    """When preseason-market is next due: the next 11:00 UTC in the window, else the window's next opening."""
    candidate = _next(now, PRESEASON_LOOK_AT)
    if preseason_market_window(candidate.date()).run:
        return candidate
    opens = date(candidate.year, *PRESEASON_MARKET_OPENS)
    if candidate.date() > opens:
        opens = date(candidate.year + 1, *PRESEASON_MARKET_OPENS)
    return datetime.combine(opens, PRESEASON_LOOK_AT, tzinfo=timezone.utc)


def in_postseason(last_regular: Optional[date], now: datetime) -> bool:
    """Whether a playoffs look at `now` has a postseason night to read (the NBA date at `now`, the 6 AM
    Eastern rule, is the night just played)."""
    return postseason_window(last_regular, nba_date_et(now))


def next_playoffs_look(last_regular: Optional[date], now: datetime) -> datetime:
    """When playoffs is next due, given this season's last regular-season night."""
    if last_regular is None:
        return now + OUT_OF_SEASON_LOOK
    candidate = _next(now, PLAYOFFS_LOOK_AT)
    # The first postseason morning: the morning after the first night past the regular season
    first = datetime.combine(last_regular + timedelta(days=2), PLAYOFFS_LOOK_AT, tzinfo=timezone.utc)
    if candidate < first:
        return first
    if in_postseason(last_regular, candidate):
        return candidate
    return now + OUT_OF_SEASON_LOOK


def next_day_turn(next_game: Optional[date], now: datetime) -> datetime:
    """When the day next turns for the engine, given the next day with a game on the schedule."""
    turn = next_et(now, DAY_TURN_AT_ET)
    return turn if next_game is not None else turn + OUT_OF_SEASON_LOOK


def next_quality_look(now: datetime) -> datetime:
    return next_et(now, QUALITY_AT_ET)
