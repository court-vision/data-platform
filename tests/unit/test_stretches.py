"""
A player's games ahead in the stretches a reader takes in (services/facts/stretches.py).
"""

from __future__ import annotations

import pytest

from services.facts.stretches import stretches

pytestmark = pytest.mark.unit

NOV_REGULAR = [
    ["2026-11-10", "2026-11-12", 2, 0.94, 32.0, 1.0],
    ["2026-11-13", "2026-11-13", 1, 0.8, 32.2, 1.0],            # the second night of a back-to-back
    ["2026-11-15", "2026-11-19", 3, 0.93, 32.0, 1.0],
    ["2026-11-20", "2026-11-20", 1, 0.79, 32.2, 1.0],
    ["2026-11-22", "2027-04-11", 60, 0.92, 32.0, 1.0],
]


def test_second_nights_count_in_the_stretch_they_fall_in():
    assert stretches(NOV_REGULAR) == [["2026-11-10", "2027-04-11", 67, 0.917, 32.0, 1.0]]
    assert stretches([]) == []


def test_a_second_night_tomorrow_stays_its_own():
    # listed as questionable for the second night: his chance there is the report's word
    tomorrow = [["2026-11-10", "2026-11-10", 1, 0.9, 32.0, 1.0], ["2026-11-11", "2026-11-11", 1, 0.5, 32.0, 1.0],
                ["2026-11-13", "2027-04-11", 60, 0.9, 32.0, 1.0]]
    assert stretches(tomorrow) == tomorrow


def test_runs_that_differ_for_another_reason_stay_apart():
    coming_back = [
        ["2026-11-10", "2026-11-10", 1, 0.45, 28.0, 1.0],
        ["2026-11-12", "2026-11-12", 1, 0.55, 30.0, 1.0],       # a day off before it: no second night
        ["2026-11-14", "2026-11-20", 4, 0.7, 31.0, 1.0],
    ]
    assert stretches(coming_back) == coming_back
    # out until a known day, which is the second night: he is not half out of both
    returning = [["2026-11-10", "2026-11-12", 2, 0.0, 30.0, 1.0], ["2026-11-13", "2026-11-13", 1, 0.75, 30.0, 1.0],
                 ["2026-11-15", "2027-04-11", 60, 0.9, 32.0, 1.0]]
    assert stretches(returning) == returning
    # nor is a man ruled out of the second night alone
    ruled_out = [["2026-11-12", "2026-11-12", 1, 0.94, 32.0, 1.0], ["2026-11-13", "2026-11-13", 1, 0.0, 32.0, 1.0]]
    assert stretches(ruled_out) == ruled_out
    # nor one who plays another role that day
    fewer_minutes = [["2026-11-10", "2026-11-12", 2, 0.94, 32.0, 1.0], ["2026-11-13", "2026-11-13", 1, 0.8, 20.0, 1.0],
                     ["2026-11-15", "2027-04-11", 60, 0.93, 32.0, 1.0]]
    assert stretches(fewer_minutes) == fewer_minutes


def test_the_runs_it_was_given_are_left_as_they_were():
    runs = [list(run) for run in NOV_REGULAR]
    stretches(runs)
    assert runs == NOV_REGULAR
