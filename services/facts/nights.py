"""When a day's games begin, and whether what an outside source says now is still how a night left it. Blocking DB, all of it."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone

from core.eastern import at_et
from cv_core.db.models.nba.games import Game
from cv_core.nba_calendar import EASTERN

# When a game starts whose time the league hasn't set, which the schedule file writes as midnight
TIME_UNSET = time(12, 0)


def starts_at(day: date, at: time | None) -> datetime:
    """When a game begins, from the day and the time stored with it."""
    return at_et(day, TIME_UNSET if at in (None, time(0)) else at).astimezone(timezone.utc)


def first_start(day: date) -> datetime | None:
    """When the first game that nba.games has for a day begins, or None when it has none."""
    return min((starts_at(day, at) for (at,) in Game.select(Game.start_time_et).where(Game.game_date == day).tuples()), default=None)


def gone_by(night: date, now: datetime) -> bool:
    """Whether what stands now is no longer how a night left it: the next day's games have begun, or that day is over."""
    after = night + timedelta(days=1)
    if now.astimezone(EASTERN).date() > after:
        return True
    first = first_start(after)
    return first is not None and now >= first
