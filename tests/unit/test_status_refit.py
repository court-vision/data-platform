"""Pricing engine step 8b: the chance behind each status refitted every morning, and the projection
reading it.

The fit and its held-out check (services/status_refit.py), how the projection's inputs map each
player's standing verdicts to the adopted table's chances (`standing_statuses`), and how the model
lets those chances set the games they speak for (`status_games`, `play_chances`, `outlooks`).
"""

from datetime import date, timedelta

import pytest

from services import live_projection_inputs
from services.live_projection_inputs import LiveInputs, projection_version, standing_statuses, with_statuses
from services.live_projection_model import (
    MAX_PLAY_CHANCE,
    Availability,
    BoxLine,
    Coefficients,
    build_morning,
    outlooks,
    play_chances,
    project,
    status_games,
)
from services.status_chances import Sample
from services.status_refit import MIN_SAMPLES, counts, fit_table, holdout, refit
from services.status_table import StatusTable, is_regular
from tests.unit.test_live_projection_model import AHEAD, AS_OF, PRIORS, STAR, STARTER, BENCH, _aaa, _coeffs, _day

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


TABLE = StatusTable(id=7, chances={"regular": {"questionable": 0.57, "probable": 0.86},
                                   "other": {"questionable": 0.08}})


def _lines(pid: int, team: str, days: list[date], minutes: float) -> list[BoxLine]:
    return [BoxLine(player_id=pid, team=team, game_id=f"{team}{d}", game_date=d, minutes=minutes, stats={})
            for d in days]


class TestTheInputs:
    AS_OF = date(2026, 12, 12)
    RECENT = [date(2026, 12, 1), date(2026, 12, 5), date(2026, 12, 9)]

    def test_a_regular_has_three_games_in_the_sixty_days_before_at_fifteen_minutes(self):
        lines = [(d, 15.0) for d in self.RECENT]
        assert is_regular(lines, self.AS_OF)
        assert not is_regular(lines[:2], self.AS_OF)
        assert not is_regular([(d, 14.9) for d in self.RECENT], self.AS_OF)
        # a game on the day itself is not before it, and one 61 days back is out of the window
        assert not is_regular(lines[:2] + [(self.AS_OF, 30.0)], self.AS_OF)
        assert not is_regular(lines[:2] + [(self.AS_OF - timedelta(days=61), 30.0)], self.AS_OF)

    def test_each_verdict_takes_the_chance_for_his_role(self):
        lines = _lines(1, "AAA", self.RECENT, 30.0) + _lines(2, "AAA", self.RECENT, 6.0)
        verdicts = [
            (1, self.AS_OF, "questionable"),
            (1, self.AS_OF + timedelta(days=1), "probable"),
            (2, self.AS_OF, "questionable"),
            (3, self.AS_OF, "out"),                     # no chance: left out
            (4, self.AS_OF - timedelta(days=1), "doubtful"),   # nothing fitted: the hand-set chance
            (5, self.AS_OF, "probable"),                # fitted for regulars only: the hand-set one
        ]
        found = standing_statuses(self.AS_OF, verdicts, lines, (), TABLE)
        assert found == {
            1: ((self.AS_OF, 0.57), (self.AS_OF + timedelta(days=1), 0.86)),
            2: ((self.AS_OF, 0.08),),
            4: ((self.AS_OF - timedelta(days=1), 0.05),),
            5: ((self.AS_OF, 0.9),),
        }

    def test_an_unfitted_verdict_is_kept_beside_a_fitted_one(self):
        verdicts = [(1, self.AS_OF, "questionable"), (1, self.AS_OF + timedelta(days=1), "out")]
        found = standing_statuses(self.AS_OF, verdicts, [], (), TABLE)
        assert found == {1: ((self.AS_OF, 0.08), (self.AS_OF + timedelta(days=1), None))}

    def test_a_player_whose_game_of_the_day_is_over_keeps_only_later_verdicts_and_his_role_counts_it(self):
        lines = _lines(1, "AAA", self.RECENT[1:] + [self.AS_OF], 30.0)
        verdicts = [(1, self.AS_OF, "questionable"), (1, self.AS_OF + timedelta(days=1), "questionable")]
        # turned: today's verdict is spent, and tonight's game makes him a regular
        assert standing_statuses(self.AS_OF, verdicts, lines, {1}, TABLE) == {
            1: ((self.AS_OF + timedelta(days=1), 0.57),)}
        # not turned (a stray line of the day aside): two games before today, so not a regular
        assert standing_statuses(self.AS_OF, verdicts, lines, (), TABLE) == {
            1: ((self.AS_OF, 0.08), (self.AS_OF + timedelta(days=1), 0.08))}

    def test_with_no_adopted_table_every_status_takes_the_hand_set_chance(self):
        verdicts = [(1, self.AS_OF, "questionable"), (2, self.AS_OF, "day_to_day"), (3, self.AS_OF, "available")]
        assert standing_statuses(self.AS_OF, verdicts, [], (), StatusTable()) == {
            1: ((self.AS_OF, 0.15),), 2: ((self.AS_OF, 0.5),)}

    def test_a_table_adopted_later_prices_the_verdicts_read_with_the_rest(self, monkeypatch):
        lines = _lines(1, "AAA", self.RECENT, 30.0)
        read = ((1, self.AS_OF, "questionable"),)
        inputs = LiveInputs(season="2026-27", as_of=self.AS_OF, lines=lines, ahead={}, priors={},
                            prior_source="cv", prior_as_of=None, teams={1: "AAA"}, ages={},
                            statuses={1: ((self.AS_OF, 0.15),)}, verdicts=read)
        # out since: the known absences were read before it, so the statuses must not see it either
        monkeypatch.setattr(live_projection_inputs, "standing_verdicts", lambda _as_of: [(1, self.AS_OF, "out")])
        monkeypatch.setattr(live_projection_inputs, "adopted_table", lambda: TABLE)

        found = with_statuses(inputs)

        assert (found.statuses, found.status_table, found.verdicts) == ({1: ((self.AS_OF, 0.57),)}, 7, read)

    def test_the_rows_name_the_table_they_read(self):
        coeffs = Coefficients.from_json({**_coeffs().to_json(), "version": "live-x"})
        assert projection_version(coeffs, None) == "live-x+status-fixed"
        assert projection_version(coeffs, 12) == "live-x+status-12"


class TestTheGames:
    DAYS = [_day(10 + 2 * i) for i in range(6)]

    def test_each_verdict_speaks_for_his_teams_first_game_on_or_after_its_date(self):
        status = ((_day(9), 0.5), (_day(12), 0.6), (_day(30), 0.7))
        # day 9 -> the game of day 10, day 12 -> day 12's, day 30 -> past the last game: nothing
        assert status_games(status, self.DAYS, _day(8)) == {0: 0.5, 1: 0.6}
        # never before the morning: a verdict two days old speaks for today's game at the earliest
        assert status_games(((_day(8), 0.5),), self.DAYS, _day(11)) == {1: 0.5}

    def test_a_later_verdict_for_the_same_game_replaces_an_earlier_one_whatever_it_says(self):
        assert status_games(((_day(9), 0.5), (_day(10), 0.86)), self.DAYS, _day(8)) == {0: 0.86}
        # a later "out" or "available" (no chance) clears it
        assert status_games(((_day(9), 0.5), (_day(10), None)), self.DAYS, _day(8)) == {}

    def test_a_fitted_status_sets_the_chance_of_its_game_and_leaves_the_rest_on_the_curve(self):
        chances = play_chances(0, False, self.DAYS, 1.0, _coeffs(), as_of=_day(9), status=((_day(10), 0.57),))
        assert chances == [0.57, 0.9, 0.9, 0.9, 0.9, 0.9]
        # a player who has missed games: the status, then his bucket's curve as before
        chances = play_chances(4, False, self.DAYS, 1.0, _coeffs(), as_of=_day(9), status=((_day(12), 0.86),))
        assert chances == pytest.approx([0.1, 0.86, 0.3, 0.4, 0.5, 0.6])
        assert play_chances(0, False, self.DAYS, 1.0, _coeffs(), as_of=_day(9), status=((_day(10), 1.0),))[0] == \
            MAX_PLAY_CHANCE

    def test_a_game_he_misses_for_certain_stays_missed(self):
        status = ((_day(10), 0.57), (_day(12), 0.57))
        out_next = play_chances(0, False, self.DAYS, 1.0, _coeffs(), Availability(out_next=True), _day(9), status)
        assert out_next == pytest.approx([0.0, 0.57, 0.2, 0.3, 0.4, 0.5])
        back = Availability(out_next=True, return_date=self.DAYS[3])
        status = ((_day(12), 0.57), (_day(16), 0.86))
        assert play_chances(4, False, self.DAYS, 1.0, _coeffs(), back, _day(9), status) == [0.0, 0.0, 0.0, 0.86, 0.8, 0.8]
        gone = Availability(out_for_season=True)
        assert play_chances(0, False, self.DAYS, 1.0, _coeffs(), gone, _day(9), status) == [0.0] * 6

    def test_a_regular_with_a_status_moves_his_teammates_minutes(self):
        morning = build_morning(_aaa(), PRIORS, AHEAD, AS_OF)
        coeffs = _coeffs(situation_slope=0.1)
        plain = outlooks(morning, coeffs)
        doubtful = outlooks(morning, coeffs, statuses={STAR: ((AS_OF, 0.1),)})
        assert doubtful[STAR].chances[0] == 0.1 and doubtful[STAR].chances[1:] == plain[STAR].chances[1:]
        assert doubtful[BENCH].missing[0] > plain[BENCH].missing[0]
        moved = project(morning, coeffs, statuses={STAR: ((AS_OF, 0.1),)})
        assert moved[BENCH].games_ahead[0].minutes > project(morning, coeffs)[BENCH].games_ahead[0].minutes
        assert moved[STARTER].games == pytest.approx(project(morning, coeffs)[STARTER].games)
