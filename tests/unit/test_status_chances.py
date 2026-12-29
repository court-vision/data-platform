"""
Chance by status, the pure half (services/status_chances.py): the fit pulled
toward the fixed table, the Brier scores, the date split, the held-out check,
and who counts as a regular. Its reads run in
tests/integration/test_status_chances_reads.py.
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from services.status_chances import (
    PRIOR,
    Sample,
    brier,
    brier_by_role,
    by_role,
    check,
    fit,
    is_regular,
    split,
    summarize,
    team_on,
)

pytestmark = pytest.mark.unit

FIXED = {"out": 0.0, "questionable": 0.15, "probable": 0.9}
DAY = date(2026, 11, 10)


def samples(status: str, played: int, sat: int, *, day: date = DAY, regular: bool = False) -> list[Sample]:
    return [Sample(day, status, True, regular)] * played + [Sample(day, status, False, regular)] * sat


def test_a_status_never_seen_keeps_the_fixed_chance():
    assert fit([], FIXED) == FIXED


def test_the_fit_is_the_share_who_played_pulled_toward_the_fixed_table():
    fitted = fit(samples("questionable", 6, 2), FIXED)

    assert fitted["questionable"] == pytest.approx((6 + PRIOR * 0.15) / (8 + PRIOR))
    assert fitted["out"] == 0.0


def test_many_samples_outweigh_the_prior():
    fitted = fit(samples("questionable", 600, 400), FIXED)

    assert fitted["questionable"] == pytest.approx(0.6, abs=0.002)


def test_statuses_that_set_no_cap_are_not_fitted():
    assert "available" not in fit(samples("available", 5, 0), FIXED)


def test_brier_scores_only_the_capped_statuses():
    scored = samples("questionable", 1, 1) + samples("available", 3, 0)

    # (0.15 - 1)^2 and (0.15 - 0)^2, averaged; the available players are not scored.
    assert brier(scored, FIXED) == pytest.approx(((0.85 ** 2) + (0.15 ** 2)) / 2)
    assert brier(samples("available", 3, 0), FIXED) is None


def test_the_split_fits_on_the_earlier_two_thirds_of_the_dates():
    days = [DAY + timedelta(days=i) for i in range(6)]

    fit_on, test_on = split(list(reversed(days)) + days)

    assert fit_on == days[:4]
    assert test_on == days[4:]


def test_a_single_date_has_nothing_to_check_on():
    assert split([DAY, DAY]) == ([DAY], [])
    assert check(samples("questionable", 1, 1), FIXED).test_players == 0


def test_the_check_fits_on_the_earlier_dates_and_scores_the_later_ones():
    later = DAY + timedelta(days=5)
    # Earlier: questionable regulars mostly played. Later: the same again.
    data = (
        samples("questionable", 8, 2, regular=True)
        + samples("questionable", 0, 10)
        + samples("questionable", 4, 1, day=DAY + timedelta(days=1), regular=True)
        + samples("questionable", 0, 5, day=DAY + timedelta(days=1))
        + samples("questionable", 4, 1, day=later, regular=True)
        + samples("questionable", 0, 5, day=later)
    )

    result = check(data, FIXED)

    assert (result.fit_since, result.fit_until, result.test_since, result.test_until) == (
        DAY, DAY + timedelta(days=1), later, later,
    )
    assert (result.fit_players, result.test_players) == (30, 10)
    assert result.brier_role < result.brier_status < result.brier_fixed
    assert result.beats_fixed and result.role_helps


def test_the_check_says_when_the_fixed_table_wins():
    later = DAY + timedelta(days=5)
    # Earlier every questionable player played; later none did.
    data = samples("questionable", 10, 0) + samples("questionable", 10, 0, day=DAY + timedelta(days=1)) \
        + samples("questionable", 0, 10, day=later)

    result = check(data, FIXED)

    assert result.brier_role > result.brier_fixed
    assert not result.beats_fixed


def test_regulars_and_others_are_fitted_apart():
    tables = by_role(samples("questionable", 9, 1, regular=True) + samples("questionable", 1, 9), FIXED)

    assert tables[True]["questionable"] > 0.6
    assert tables[False]["questionable"] < 0.15
    regular_sat = [Sample(DAY, "questionable", False, True)]
    assert brier_by_role(regular_sat, tables) == pytest.approx(tables[True]["questionable"] ** 2)


def test_the_summary_lists_the_table_then_the_statuses_it_does_not_cap():
    read = summarize("morning", samples("questionable", 3, 1, regular=True) + samples("available", 2, 0), FIXED)

    assert [row.status for row in read.statuses] == ["out", "questionable", "probable", "available"]
    questionable = read.statuses[1]
    assert questionable.fixed == 0.15
    assert (questionable.everyone.players, questionable.everyone.played, questionable.everyone.share) == (4, 3, 0.75)
    assert (questionable.regulars.players, questionable.others.players) == (4, 0)
    assert questionable.others.fitted == 0.15
    available = read.statuses[3]
    assert available.fixed is None and available.everyone.fitted is None
    assert read.statuses[0].everyone.players == 0 and read.statuses[0].everyone.share is None


def test_a_regular_has_three_games_of_fifteen_minutes_in_the_sixty_days_before():
    games = [(DAY - timedelta(days=d), 20.0) for d in (1, 3, 5)]

    assert is_regular(games, DAY)
    assert not is_regular(games[:2], DAY)                                      # two games
    assert not is_regular([(d, 10.0) for d, _ in games], DAY)                  # ten minutes
    assert not is_regular([(d - timedelta(days=60), m) for d, m in games], DAY)  # too long ago
    assert not is_regular([(DAY, 30.0)] + games[:2], DAY)                      # the day itself does not count


def test_a_traded_players_team_on_a_date_comes_from_his_own_lines():
    lines = [(DAY - timedelta(days=10), 30.0, "DAL"), (DAY - timedelta(days=2), 30.0, "DAL"),
             (DAY, 30.0, "DAL"), (DAY + timedelta(days=5), 30.0, "LAL")]

    assert team_on(lines, DAY, "LAL") == "DAL"                          # his line that day
    assert team_on(lines, DAY - timedelta(days=1), "LAL") == "DAL"      # his last before it
    assert team_on(lines, DAY + timedelta(days=7), "LAL") == "LAL"
    assert team_on(lines[3:], DAY, "BOS") == "LAL"                      # only a line after it
    assert team_on([], DAY, "BOS") == "BOS"                             # no lines: his profile's


def test_a_regular_has_three_games_in_the_sixty_days_before_at_fifteen_minutes():
    as_of, recent = date(2026, 12, 12), [date(2026, 12, 1), date(2026, 12, 5), date(2026, 12, 9)]
    lines = [(d, 15.0) for d in recent]
    assert is_regular(lines, as_of)
    assert not is_regular(lines[:2], as_of)
    assert not is_regular([(d, 14.9) for d in recent], as_of)
    # a game on the day itself is not before it, and one 61 days back is out of the window
    assert not is_regular(lines[:2] + [(as_of, 30.0)], as_of)
    assert not is_regular(lines[:2] + [(as_of - timedelta(days=61), 30.0)], as_of)
