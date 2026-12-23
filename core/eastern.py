"""Clock times in New York, where the league's day and the jobs that follow it are kept."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

from cv_core.nba_calendar import EASTERN


def at_et(day: date, at: time) -> datetime:
    """`at` on `day` in New York, whatever its offset that day."""
    return EASTERN.localize(datetime.combine(day, at))


def next_et(now: datetime, at: time) -> datetime:
    """The first `at` in New York after `now` (aware)."""
    today = now.astimezone(EASTERN).date()
    first = at_et(today, at)
    return first if first > now else at_et(today + timedelta(days=1), at)


def clock_et(moment: datetime) -> str:
    """An aware moment as a person reads it: Eastern, to the minute."""
    return moment.astimezone(EASTERN).strftime("%H:%M ET")
