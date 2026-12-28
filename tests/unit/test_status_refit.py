"""The chance behind each injury status, refitted every morning (pricing engine step 8b): the fit and
its held-out check (services/status_refit.py). What a chance does to a price is the engine's.
"""

from datetime import date, timedelta

import pytest

from services.status_chances import Sample
from services.status_refit import MIN_SAMPLES, counts, fit_table, holdout, refit
from services.status_table import is_regular

pytestmark = pytest.mark.unit

D0 = date(2026, 11, 1)


def _samples(day: date, status: str, regular: bool, played: int, missed: int) -> list[Sample]:
    return [Sample(day, status, True, regular)] * played + [Sample(day, status, False, regular)] * missed


class TestTheFit:
    def test_a_status_gets_the_share_who_played_for_its_role_when_seen_often_enough(self):
        samples = (
            _samples(D0, "questionable", True, 12, 8)          # 20 regulars: 0.6
            + _samples(D0, "questionable", False, 2, 18)       # 20 others: 0.1
            + _samples(D0, "probable", True, 18, 1)            # 19: too few, no number
            + _samples(D0, "out", True, 5, 95)                 # out is never fitted
            + _samples(D0, "available", False, 30, 0)          # nor is available
        )
        table = fit_table(samples)
        assert table == {"regular": {"questionable": 0.6}, "other": {"questionable": 0.1}}
        # every status seen is counted, fitted or not
        assert counts(samples)["regular"] == {"out": [100, 5], "probable": [19, 18], "questionable": [20, 12]}

    def test_no_pull_toward_the_hand_set_table(self):
        table = fit_table(_samples(D0, "doubtful", False, 10, 10))
        assert table["other"] == {"doubtful": 0.5}      # the hand-set table says 0.05

    def test_it_is_adopted_when_it_beats_the_hand_set_table_on_the_later_third(self):
        days = [D0 + timedelta(days=i) for i in range(9)]
        # questionable regulars play 60% of the time, every day; the hand-set table says 0.15
        samples = [s for day in days for s in _samples(day, "questionable", True, 6, 4)]
        tested, b_fixed, b_fitted = holdout(samples)
        assert tested == 30          # the last 3 of 9 dates, 10 a day
        assert b_fitted == pytest.approx(0.24) and b_fixed == pytest.approx(0.6 * 0.85 ** 2 + 0.4 * 0.15 ** 2)
        found = refit(samples, days, days[-1] + timedelta(days=1))
        assert found.adopted and found.chances["regular"] == {"questionable": 0.6}
        assert (found.since, found.until, found.dates, found.test_players) == (days[0], days[-1], 9, 30)

    def test_it_is_not_adopted_when_the_hand_set_table_does_better_held_out(self):
        days = [D0 + timedelta(days=i) for i in range(9)]
        # 70% of questionable others played early on, 10% later: the fit misleads on the later third
        samples = [s for day in days[:6] for s in _samples(day, "questionable", False, 7, 3)]
        samples += [s for day in days[6:] for s in _samples(day, "questionable", False, 1, 9)]
        found = refit(samples, days, days[-1] + timedelta(days=1))
        assert found.brier_fitted > found.brier_fixed and not found.adopted

    def test_nothing_to_hold_out_or_nothing_fitted_is_never_adopted(self):
        assert not refit([], [], D0).adopted
        few = _samples(D0, "questionable", True, 5, 5) + _samples(D0 + timedelta(days=1), "questionable", True, 5, 5)
        found = refit(few, [D0, D0 + timedelta(days=1)], D0 + timedelta(days=2))
        # 20 in all fit a number, but the earlier date alone fits none, so nothing was held out
        assert found.chances["regular"] == {"questionable": 0.5} and found.test_players == 0
        assert not found.adopted
        assert MIN_SAMPLES == 20


def test_a_regular_has_three_games_in_the_sixty_days_before_at_fifteen_minutes():
    as_of, recent = date(2026, 12, 12), [date(2026, 12, 1), date(2026, 12, 5), date(2026, 12, 9)]
    lines = [(d, 15.0) for d in recent]
    assert is_regular(lines, as_of)
    assert not is_regular(lines[:2], as_of)
    assert not is_regular([(d, 14.9) for d in recent], as_of)
    # a game on the day itself is not before it, and one 61 days back is out of the window
    assert not is_regular(lines[:2] + [(as_of, 30.0)], as_of)
    assert not is_regular(lines[:2] + [(as_of - timedelta(days=61), 30.0)], as_of)
