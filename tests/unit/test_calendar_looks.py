"""
services/steps/calendar_looks.py: when preseason-market and playoffs are next due (backend migration 0075).
Each looks only inside its stretch of the calendar, and outside it once at the stretch's start (or,
with no postseason it can see, once a month).
"""

from datetime import date, datetime, timezone

import pytest

from services.steps import calendar_looks as looks

pytestmark = pytest.mark.unit


def utc(y, m, d, hh=0, mm=0, ss=0):
    return datetime(y, m, d, hh, mm, ss, tzinfo=timezone.utc)


@pytest.mark.parametrize("now, expected", [
    (utc(2026, 12, 18, 9, 50), utc(2027, 8, 15, 11)),        # in season: the window's next opening
    (utc(2027, 8, 14, 11, 0, 1), utc(2027, 8, 15, 11)),      # the day before it opens
    (utc(2027, 8, 15, 10, 59), utc(2027, 8, 15, 11)),        # its first morning, before the look
    (utc(2027, 8, 15, 11, 0, 1), utc(2027, 8, 16, 11)),      # each day of the window
    (utc(2027, 10, 30, 11, 0, 1), utc(2027, 10, 31, 11)),    # its last day still looks
    (utc(2027, 10, 31, 11, 0, 1), utc(2028, 8, 15, 11)),     # then the next year's opening
])
def test_preseason_market_looks_each_morning_of_the_window_and_once_outside_it(now, expected):
    assert looks.next_preseason_look(now) == expected


LAST_REGULAR = date(2027, 4, 11)


@pytest.mark.parametrize("now, expected", [
    (utc(2026, 12, 18, 9, 50), utc(2027, 4, 13, 6)),         # in season: the first postseason morning
    (utc(2027, 4, 12, 6, 0, 1), utc(2027, 4, 13, 6)),        # the morning after the last regular night
    (utc(2027, 4, 13, 6, 0, 1), utc(2027, 4, 14, 6)),        # each postseason morning
    (utc(2027, 6, 25, 6, 0, 1), utc(2027, 6, 26, 6)),        # the 75th night's morning still looks
    (utc(2027, 6, 26, 6, 0, 1), utc(2027, 7, 26, 6, 0, 1)),  # past the postseason: in 30 days
])
def test_playoffs_looks_each_postseason_morning_and_once_before_it(now, expected):
    assert looks.next_playoffs_look(LAST_REGULAR, now) == expected


def test_playoffs_with_no_season_stored_looks_again_in_30_days():
    assert looks.next_playoffs_look(None, utc(2027, 9, 1, 6)) == utc(2027, 10, 1, 6)


@pytest.mark.parametrize("now, postseason", [
    (utc(2027, 4, 12, 6), False),   # the night just played is the last regular one
    (utc(2027, 4, 13, 6), True),    # the first night after it (the play-in)
    (utc(2027, 6, 26, 6), True),    # the 75th night
    (utc(2027, 6, 27, 6), False),
])
def test_a_look_reads_the_night_just_played(now, postseason):
    assert looks.in_postseason(LAST_REGULAR, now) is postseason


def test_every_look_lands_on_a_morning_that_runs():
    """A look set inside or before a stretch lands inside it: the routes never wake for nothing there."""
    from cv_core.nba_calendar import nba_date_et
    from services.facts.gates import preseason_market_window

    now, mornings = utc(2026, 12, 18, 9, 50), 0
    while True:
        nxt = looks.next_playoffs_look(LAST_REGULAR, now)
        if not looks.in_postseason(LAST_REGULAR, nxt):
            break
        mornings, now = mornings + 1, nxt
    assert mornings == 75 and nxt == now + looks.OUT_OF_SEASON_LOOK

    now, mornings = utc(2027, 1, 1), 0
    while True:
        nxt = looks.next_preseason_look(now)
        if nxt.year != 2027:
            break
        assert preseason_market_window(nba_date_et(nxt)).run
        mornings, now = mornings + 1, nxt
    assert mornings == 78                                     # Aug 15 to Oct 31
