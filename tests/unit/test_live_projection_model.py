"""The live projection's pure parts: the morning built from box scores, each
game's chance of being played, minutes by situation, the per-minute line, and
the line per game left that prices any window.

Every season below is built by hand so each number can be checked on paper;
the committed coefficients file is checked for shape, not for its values.
"""

import json
from dataclasses import replace
from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from fits.live_projection_model import (
    BUCKETS,
    HORIZON,
    MAX_MINUTES,
    MAX_PLAY_CHANCE,
    PRE_DEBUT,
    VOLUME_KEYS,
    BenchShare,
    Coefficients,
    GameAhead,
    Level,
    PlayerState,
    Positions,
    bucket,
    build_morning,
    compress,
    development_of,
    expand,
    game_prior_games,
    game_slope,
    games_missed,
    league_level,
    minutes_for,
    outlooks,
    play_chances,
    play_lean,
    play_share,
    position_overlap,
    prior_totals,
    prior_usage,
    project,
    rates_of,
    return_depth,
    return_ramp,
    role_of,
    second_night_share,
    second_nights,
    usage_of,
)
from fits.live_projection_rows import COEFFICIENTS_PATH, RATE_DECIMALS, row_of
from services.live_notes import RoleNote
from services.live_projection_shapes import LINE_KEYS, Availability, BoxLine, Prior, Word

pytestmark = pytest.mark.unit

PER_MINUTE = {"pts": 0.66, "reb": 0.2, "ast": 0.15, "stl": 0.03, "blk": 0.02, "tov": 0.06,
              "fgm": 0.24, "fga": 0.5, "fg3m": 0.06, "fg3a": 0.16, "ftm": 0.12, "fta": 0.15}

HEALTHY = (0.0,) + (0.9,) * HORIZON
# A player who is out comes back a tenth at a time, up to four games in five
RETURNING = (0.0,) + tuple(min(0.1 * k, 0.8) for k in range(1, HORIZON + 1))


def _coeffs(**over) -> Coefficients:
    base = dict(
        plays=(HEALTHY,) + (RETURNING,) * (BUCKETS - 1),
        played_once_back=(0.8,) * BUCKETS,
        lean_prior_share=0.0, lean_attendance=0.0, mean_prior_share=0.7, mean_attendance=0.85,
        minutes_prior_games=0.0, minutes_half_life=0.0, situation_slope=0.0, own_slope_ridge=0.0,
        usage_slope=0.0, development={},
        prior_weights={k: 400.0 for k in VOLUME_KEYS} | {"fg2": 300.0, "fg3": 300.0, "ft": 150.0},
    )
    return Coefficients(**(base | over))


def _prior(minutes=30.0, games=70.0, per_minute=PER_MINUTE) -> Prior:
    return Prior(minutes=minutes, games=games, per_game={k: v * minutes for k, v in per_minute.items()})


def _line(pid, team, game, day, minutes, per_minute=PER_MINUTE) -> BoxLine:
    return BoxLine(player_id=pid, team=team, game_id=game, game_date=day, minutes=minutes,
                   stats={k: v * minutes for k, v in per_minute.items()})


D = date(2026, 11, 1)


def _day(n: int) -> date:
    return D + timedelta(days=n)


STAR, STARTER, BENCH, LATE, MOVED, NEW = 1, 2, 3, 4, 5, 7
PRIORS = {STAR: _prior(34.0), STARTER: _prior(30.0), BENCH: _prior(12.0), LATE: _prior(28.0), MOVED: _prior(26.0)}


def _aaa(star_games=(0, 1, 3), bench_minutes=(12, 12, 22, 12)) -> list[BoxLine]:
    """AAA's first four games, two days apart. The star sits out the ones not listed."""
    lines = []
    for g in range(4):
        day, game = _day(2 * g), f"a{g}"
        if g in star_games:
            lines.append(_line(STAR, "AAA", game, day, 34.0))
        lines.append(_line(STARTER, "AAA", game, day, 30.0))
        lines.append(_line(BENCH, "AAA", game, day, float(bench_minutes[g])))
    return lines


AHEAD = {"AAA": [_day(8 + 2 * i) for i in range(10)]}
AS_OF = _day(8)


class TestBuckets:
    @pytest.mark.parametrize("streak,expected", [(0, 0), (1, 1), (2, 2), (3, 3), (4, 3), (5, 4), (7, 4),
                                                 (8, 5), (12, 5), (13, 6), (20, 6), (21, 7), (60, 7)])
    def test_a_longer_absence_is_a_later_bucket(self, streak, expected):
        assert bucket(streak) == expected

    def test_possessions_are_shots_trips_to_the_line_and_turnovers(self):
        assert usage_of({"fga": 15, "fta": 5, "tov": 2}) == pytest.approx(19.2)


class TestCoefficients:
    def test_they_survive_a_round_trip_through_json(self):
        coeffs = _coeffs(situation_slope=0.04, development={"u22": 0.06}, version="t-1")
        back = Coefficients.from_json(json.loads(json.dumps(coeffs.to_json())))
        assert back == replace(coeffs, plays=back.plays, played_once_back=back.played_once_back)
        assert back.plays[0][1] == 0.9 and back.plays[3][5] == 0.5 and back.version == "t-1"

    ROLE = {"minutes": [4.0, 12.0, 20.0], "shares": [0.5, 0.8, 1.0]}
    WORDS = {"available": [0.9] * PRE_DEBUT, "cleared": [0.9] * PRE_DEBUT,
             "carried": [None] + [0.1] * (PRE_DEBUT - 1), "quiet": [None] + [0.3] * (PRE_DEBUT - 1), "half_life": 2.0}

    def _doc(self, **games) -> dict:
        doc = json.loads(json.dumps(_coeffs().to_json()))
        doc["games"].update(json.loads(json.dumps(games)))
        return doc

    def test_the_shares_and_the_words_survive_the_round_trip_too(self):
        coeffs = Coefficients.from_json(self._doc(role=self.ROLE, words=self.WORDS))
        assert coeffs.role_shares == (0.5, 0.8, 1.0) and coeffs.carried[:2] == (None, 0.1) and coeffs.word_half_life == 2.0
        assert Coefficients.from_json(json.loads(json.dumps(coeffs.to_json()))) == coeffs

    SECOND = {"minutes": [5.0, 20.0, 34.0], "shares": [1.1, 1.0, 0.9], "age": 0.08, "out": 0.06, "own": 10.0}

    def test_a_second_nights_share_survives_it_and_a_file_from_before_it_has_none(self):
        coeffs = Coefficients.from_json(self._doc(second_nights=self.SECOND))
        assert (coeffs.second_shares, coeffs.second_age, coeffs.second_out, coeffs.second_own) == ((1.1, 1.0, 0.9), 0.08, 0.06, 10.0)
        assert Coefficients.from_json(json.loads(json.dumps(coeffs.to_json()))) == coeffs
        assert Coefficients.from_json(self._doc()).second_minutes == () and "second_nights" not in _coeffs().to_json()["games"]

    @pytest.mark.parametrize("over", [
        {"minutes": [5.0, 20.0]}, {"minutes": [20.0, 5.0, 34.0]}, {"shares": [1.1, 1.0, 0.0]}, {"shares": [2.1, 1.0, 0.9]},
        {"age": 1.0}, {"out": float("nan")}, {"own": 0.0},
    ])
    def test_a_second_nights_share_that_cannot_be_is_refused(self, over):
        with pytest.raises(ValueError, match="second_nights"):
            Coefficients.from_json(self._doc(second_nights=self.SECOND | over))

    @pytest.mark.parametrize("games", [
        {"role": {"minutes": [4.0, 12.0], "shares": [0.5, 0.8, 1.0]}},          # a share with no minutes
        {"role": {"minutes": [12.0, 4.0, 20.0], "shares": [0.5, 0.8, 1.0]}},    # not rising
        {"role": {"minutes": [4.0, 12.0, 20.0], "shares": [0.5, 0.8, 1.2]}},    # not a share
        {"words": WORDS | {"quiet": [0.3]}},                                    # a bucket missing
        {"words": WORDS | {"cleared": [1.5] * PRE_DEBUT}},                      # not a chance
        {"words": WORDS | {"half_life": -1.0}},
    ])
    def test_shares_and_words_that_make_no_chances_are_refused(self, games):
        with pytest.raises(ValueError):
            Coefficients.from_json(self._doc(**games))

    def test_the_committed_file_has_a_curve_for_every_bucket(self):
        doc = json.loads(COEFFICIENTS_PATH.read_text())
        coeffs = Coefficients.from_json(doc)
        assert len(coeffs.plays) == BUCKETS and len(coeffs.played_once_back) == BUCKETS
        for row in coeffs.plays:
            assert len(row) == HORIZON + 1 and all(0.0 <= v <= 1.0 for v in row)
        # A healthy regular is likelier to play tonight than a game months away, and than a player who is out
        assert coeffs.plays[0][1] > 0.9 > coeffs.plays[0][40] > coeffs.plays[PRE_DEBUT][40]
        assert coeffs.plays[0][1] > coeffs.plays[1][1] > coeffs.plays[5][1]
        assert set(coeffs.prior_weights) == set(VOLUME_KEYS) | {"fg2", "fg3", "ft"}
        # The deepest bench plays about half of a regular's games, and a cleared player far more than a carried one
        assert coeffs.role_shares[0] < 0.7 and coeffs.role_shares[-1] == 1.0
        assert coeffs.cleared[1] > coeffs.quiet[1] > coeffs.carried[1] and coeffs.carried[0] is None
        # On a second night the bench plays more than it does on another, and a starter less
        assert coeffs.second_shares[0] > 1.0 > coeffs.second_shares[-1] > 0.8
        assert coeffs.second_age > 0.0 and coeffs.second_out > 0.0 and coeffs.second_own > 0.0
        assert coeffs.version.startswith("live-") and doc["backtest"]["by_days_after_opening_night"]


class TestTheMorning:
    def test_a_game_is_filed_under_the_regulars_who_sat_it_out(self):
        morning = build_morning(_aaa(), PRIORS, AHEAD, AS_OF)

        bench = morning.players[BENCH]
        # The star (34 minutes established) missed the third game and nobody else did
        assert bench.vacated == [0.0, 0.0, 34.0, 0.0] and bench.minutes == [12.0, 12.0, 22.0, 12.0]
        assert bench.vacated_usage[2] == pytest.approx(prior_usage(PRIORS[STAR])) and bench.current == [True] * 4
        assert (bench.streak, bench.team, bench.team_played, bench.n) == (0, "AAA", 4, 4)
        # The regulars: the two who play 20 or more a night, both in the latest game
        assert {(m.player_id, m.streak, m.pre) for m in morning.rosters["AAA"]} == {(STAR, 0, False), (STARTER, 0, False)}
        assert bench.totals["min"] == 58.0 and bench.totals["reb"] == pytest.approx(0.2 * 58)

    def test_a_regular_who_sat_out_the_latest_games_is_on_the_roster_as_out(self):
        morning = build_morning(_aaa(star_games=(0, 1)), PRIORS, AHEAD, AS_OF)

        assert morning.players[STAR].streak == 2
        assert {(m.player_id, m.streak) for m in morning.rosters["AAA"]} == {(STAR, 2), (STARTER, 0)}
        assert morning.players[BENCH].vacated == [0.0, 0.0, 34.0, 34.0]

    def test_a_projected_player_is_out_from_the_opener_until_his_first_game(self):
        lines = _aaa() + [_line(LATE, "AAA", "a2", _day(4), 28.0), _line(LATE, "AAA", "a3", _day(6), 28.0)]
        morning = build_morning(lines, PRIORS, AHEAD, AS_OF)

        # 28 minutes were missing from the first two games, before his debut
        assert morning.players[STARTER].vacated == [28.0, 28.0, 34.0, 0.0]
        assert morning.players[LATE].pre is False and morning.players[LATE].n == 2

    def test_a_projected_player_with_no_game_yet_waits_on_the_team_he_is_on(self):
        priors = PRIORS | {NEW: _prior(31.0)}
        morning = build_morning(_aaa(), priors, AHEAD, AS_OF, teams={NEW: "AAA"})

        new = morning.players[NEW]
        assert (new.pre, new.streak, new.n, new.team, new.team_played) == (True, 4, 0, "AAA", 4)
        assert (NEW, 4, True) in {(m.player_id, m.streak, m.pre) for m in morning.rosters["AAA"]}
        assert morning.players[STARTER].vacated == [31.0, 31.0, 65.0, 31.0]
        # Without a team he is nowhere: the box scores cannot place a player who has not played
        assert NEW not in build_morning(_aaa(), priors, AHEAD, AS_OF).players

    def test_a_traded_player_is_out_for_the_old_team_until_he_plays_for_the_new_one(self):
        bbb = [_line(90 + i, "BBB", f"b{g}", day, 30.0) for g, day in enumerate((_day(1), _day(3), _day(5)))
               for i in range(2)]
        lines = _aaa() + bbb + [
            _line(MOVED, "AAA", "a0", _day(0), 26.0), _line(MOVED, "AAA", "a1", _day(2), 26.0),
            _line(MOVED, "BBB", "b2", _day(5), 26.0),
        ]
        morning = build_morning(lines, PRIORS, AHEAD | {"BBB": [_day(9)]}, AS_OF)

        moved = morning.players[MOVED]
        assert (moved.team, moved.streak, moved.current) == ("BBB", 0, [False, False, True])
        # AAA's third game (Nov 5) came before his first for BBB (Nov 6): he and the star both sat it out.
        # Its fourth came after, and he was no longer theirs to miss.
        assert morning.players[STARTER].vacated == [0.0, 0.0, 60.0, 0.0]
        assert MOVED in {m.player_id for m in morning.rosters["BBB"]}
        assert MOVED not in {m.player_id for m in morning.rosters["AAA"]}

    def test_a_player_traded_since_his_last_game_is_out_for_his_new_team(self):
        bbb = [_line(90 + i, "BBB", f"b{g}", day, 30.0) for g, day in enumerate((_day(1), _day(3), _day(7)))
               for i in range(2)]
        lines = _aaa() + bbb + [_line(MOVED, "AAA", "a0", _day(0), 26.0), _line(MOVED, "AAA", "a1", _day(2), 26.0)]
        morning = build_morning(lines, PRIORS, AHEAD, AS_OF, teams={MOVED: "BBB"})

        moved = morning.players[MOVED]
        # BBB has played twice since his last game, on Nov 3
        assert (moved.team, moved.streak, moved.current) == ("BBB", 2, [False, False])
        assert (MOVED, 2) in {(m.player_id, m.streak) for m in morning.rosters["BBB"]}
        assert morning.players[90].vacated == [0.0, 26.0, 26.0]

    def test_only_games_before_the_morning_are_played(self):
        lines = _aaa() + [_line(STAR, "AAA", "a4", AS_OF, 34.0)]
        morning = build_morning(lines, PRIORS, {"AAA": [_day(6), AS_OF, _day(10)]}, AS_OF)

        assert morning.players[STAR].n == 3 and morning.players[STAR].team_played == 4
        assert morning.ahead["AAA"] == [AS_OF, _day(10)]


class TestTheDaysFinishedGames:
    """A game of the morning's own day counts once it is over (`finished`): the season moves on to
    what the next morning would hold for its team, and nothing else changes."""

    # AAA's fifth game is on AS_OF; BBB plays that day too, later
    TODAY = [_line(STAR, "AAA", "a4", AS_OF, 34.0), _line(STARTER, "AAA", "a4", AS_OF, 30.0),
             _line(BENCH, "AAA", "a4", AS_OF, 14.0)]
    AHEAD = {"AAA": [_day(8 + 2 * i) for i in range(10)], "BBB": [AS_OF, _day(9)]}

    def test_without_it_the_days_lines_are_not_played_yet(self):
        assert build_morning(_aaa() + self.TODAY, PRIORS, self.AHEAD, AS_OF) == \
            build_morning(_aaa(), PRIORS, self.AHEAD, AS_OF)

    def test_a_finished_game_is_played_and_its_team_plays_next_after_the_day(self):
        now = build_morning(_aaa() + self.TODAY, PRIORS, self.AHEAD, AS_OF, finished={"a4"})
        tomorrow = build_morning(_aaa() + self.TODAY, PRIORS, self.AHEAD, _day(9))

        assert now.players == tomorrow.players and now.rosters == tomorrow.rosters
        assert now.players[BENCH].minutes == [12.0, 12.0, 22.0, 12.0, 14.0]
        assert now.ahead["AAA"] == tomorrow.ahead["AAA"] == AHEAD["AAA"][1:]
        # BBB has not played its game of the day: it is still ahead
        assert now.ahead["BBB"] == [AS_OF, _day(9)]

    def test_a_finished_game_on_another_day_changes_nothing(self):
        assert build_morning(_aaa(), PRIORS, self.AHEAD, AS_OF, finished={"a1"}) == \
            build_morning(_aaa(), PRIORS, self.AHEAD, AS_OF)


class TestGames:
    DAYS = [_day(10 + 2 * i) for i in range(6)]

    def test_a_healthy_player_follows_his_curve_and_a_lean_scales_it(self):
        assert play_chances(0, False, self.DAYS, 1.0, _coeffs()) == [0.9] * 6
        assert play_chances(0, False, self.DAYS, 0.5, _coeffs()) == [0.45] * 6
        # Never a certainty
        assert play_chances(0, False, self.DAYS, 2.0, _coeffs()) == [MAX_PLAY_CHANCE] * 6

    def test_a_player_who_is_out_comes_back_along_the_curve_of_players_out_as_long(self):
        chances = play_chances(4, False, self.DAYS, 1.0, _coeffs())
        assert chances == pytest.approx([0.1, 0.2, 0.3, 0.4, 0.5, 0.6])
        assert play_chances(0, True, self.DAYS, 1.0, _coeffs()) == pytest.approx(chances)

    def test_ruled_out_of_the_next_game_he_misses_it_and_is_then_a_player_who_has_missed_one_more(self):
        chances = play_chances(0, False, self.DAYS, 1.0, _coeffs(), Availability(out_next=True))
        assert chances == pytest.approx([0.0, 0.1, 0.2, 0.3, 0.4, 0.5])

    def test_a_known_return_date_replaces_the_curve(self):
        known = Availability(out_next=True, return_date=self.DAYS[3])
        chances = play_chances(4, False, self.DAYS, 1.0, _coeffs(), known, as_of=_day(9))
        assert chances == [0.0, 0.0, 0.0, 0.8, 0.8, 0.8]
        # His own lean moves the share he plays once back
        assert play_chances(4, False, self.DAYS, 1.1, _coeffs(), known, as_of=_day(9))[3:] == pytest.approx([0.88] * 3)

    def test_a_return_date_that_has_passed_or_belongs_to_a_player_who_is_playing_is_not_believed(self):
        passed = Availability(out_next=True, return_date=_day(5))
        assert play_chances(4, False, self.DAYS, 1.0, _coeffs(), passed, as_of=_day(9)) == pytest.approx(
            [0.0, 0.1, 0.2, 0.3, 0.4, 0.5])
        # A curated date left behind on a player who is back on the floor
        stale = Availability(return_date=self.DAYS[3])
        assert play_chances(0, False, self.DAYS, 1.0, _coeffs(), stale, as_of=_day(9)) == [0.9] * 6

    def test_a_season_written_off_is_no_games(self):
        gone = Availability(out_for_season=True, return_date=self.DAYS[1])
        assert play_chances(0, True, self.DAYS, 1.0, _coeffs(), gone) == [0.0] * 6

    def test_the_lean_reads_his_projected_games_and_this_seasons_attendance(self):
        coeffs = _coeffs(lean_prior_share=0.5, lean_attendance=0.2)
        state = PlayerState(player_id=1, team="AAA", minutes=[30.0] * 10, team_played=10, prior=_prior(games=82 * 0.9))
        # 0.8 + 0.5 x (0.9 - 0.7) + 0.2 x (1.0 - 0.85), against the bucket's 0.8
        assert play_lean(state, coeffs) == pytest.approx(0.93 / 0.8)
        fragile = replace(state, prior=_prior(games=82 * 0.5), minutes=[30.0] * 5)
        assert play_lean(fragile, coeffs) == pytest.approx((0.8 - 0.1 - 0.2 * 0.35) / 0.8)
        # Nothing projects him: the bucket's own curve
        assert play_lean(replace(state, prior=None), coeffs) == 1.0
        # Bounded both ways
        assert play_lean(replace(state, prior=_prior(games=0.0), minutes=[]), _coeffs(lean_prior_share=5.0)) == 0.25

    def test_a_projection_with_no_games_leans_neither_way_on_them(self):
        """ESPN's projection can carry no games: unknown, not zero, so only
        this season's attendance leans him."""
        coeffs = _coeffs(lean_prior_share=0.5, lean_attendance=0.2)
        state = PlayerState(player_id=1, team="AAA", minutes=[30.0] * 10, team_played=10, prior=_prior(games=None))
        # 0.8 + 0.5 x 0 + 0.2 x (1.0 - 0.85), against the bucket's 0.8
        assert play_lean(state, coeffs) == pytest.approx(0.83 / 0.8)
        assert play_lean(replace(state, prior=_prior(games=0.0)), coeffs) < play_lean(state, coeffs)
        # Its shooting is counted over a full season, not over one game
        assert prior_totals(_prior(games=None))["fga"] == pytest.approx(prior_totals(_prior(games=82.0))["fga"])


class TestTheWordOnHisNextGame:
    """What a player's own team's games say of his next one: how much he plays (`play_share`), and what the
    injury reports have said of it (`word_chance`). The engine's `chance_tests` (features,
    engine/src/model.rs) hold the same cases."""

    DAYS = [_day(10 + i) for i in range(4)]
    OUT = Word(was_out=True)

    @staticmethod
    def _coeffs() -> Coefficients:
        """0.9 for a healthy player and 0.5 for one who has missed games, a bench that plays half as often,
        and words that say nothing twice."""
        return _coeffs(
            plays=((0.9,) * (HORIZON + 1),) + ((0.5,) * (HORIZON + 1),) * (BUCKETS - 1),
            role_minutes=(4.0, 12.0, 20.0), role_shares=(0.5, 0.8, 1.0),
            available=(0.96,) * PRE_DEBUT, cleared=(0.98,) * PRE_DEBUT,
            carried=(None,) + (0.1,) * (PRE_DEBUT - 1), quiet=(None,) + (0.3,) * (PRE_DEBUT - 1),
            word_half_life=1.0,
        )

    def _chances(self, streak, known=None, status=None, word=None, share=1.0) -> list[float]:
        return play_chances(
            streak, False, self.DAYS, 1.0, self._coeffs(), known, self.DAYS[0], status, word=word, share=BenchShare(share))

    def test_a_player_down_the_bench_has_a_share_of_a_regulars_chances(self):
        coeffs = self._coeffs()
        shares = [play_share(m, coeffs) for m in (2.0, 4.0, 8.0, 12.0, 16.0, 20.0, 34.0)]
        assert shares == pytest.approx([0.5, 0.5, 0.65, 0.8, 0.9, 1.0, 1.0])
        # No minutes to read, or coefficients that hold no shares: a regular's
        assert play_share(None, coeffs) == play_share(2.0, _coeffs()) == 1.0
        assert self._chances(0, share=0.5) == pytest.approx([0.45] * 4)

    def test_out_of_the_last_game_his_next_is_what_the_reports_have_said_of_it_since(self):
        # Nothing yet, his team's report without him, and the report that names him available
        assert self._chances(1, word=self.OUT) == pytest.approx([0.1, 0.3, 0.4, 0.45])
        assert self._chances(1, word=replace(self.OUT, filed=True)) == pytest.approx([0.98, 0.74, 0.62, 0.56])
        assert self._chances(1, word=replace(self.OUT, available=True))[0] == pytest.approx(0.96)

    def test_a_miss_no_report_explained_is_read_apart_from_one_it_did(self):
        assert self._chances(1, word=Word(filed=True), share=0.5) == pytest.approx([0.15, 0.2, 0.225, 0.2375])

    def test_a_healthy_players_report_says_something_of_his_next_game_alone(self):
        assert self._chances(0, word=Word(filed=True)) == pytest.approx([0.98, 0.9, 0.9, 0.9])
        assert self._chances(0, word=Word()) == [0.9] * 4

    def test_a_status_goes_before_the_word_and_the_games_after_it_follow(self):
        listed = ((self.DAYS[0], 0.6),)
        # Taken as it stands whatever his share: it was counted on players of his role
        assert self._chances(1, status=listed, word=self.OUT, share=0.5) == pytest.approx(
            [0.6, 0.425, 0.3375, 0.29375])
        assert self._chances(0, status=((self.DAYS[0], 0.5),)) == pytest.approx([0.5, 0.7, 0.8, 0.85])

    def test_an_absence_that_is_known_goes_before_the_word(self):
        ruled = Availability(out_next=True)
        assert self._chances(1, ruled, word=self.OUT) == [0.0, 0.5, 0.5, 0.5]
        # A note that has him out now is the reading, not the report
        noted = Availability(out_now=True)
        assert self._chances(1, noted, word=self.OUT) == [0.5] * 4
        # With a return date: nothing before it, and his share of the games once back from it
        back = replace(noted, return_date=self.DAYS[1])
        assert self._chances(1, back, word=self.OUT, share=0.5) == pytest.approx([0.0, 0.4, 0.4, 0.4])


class TestRole:
    def _bench(self, **over) -> PlayerState:
        base = dict(player_id=BENCH, team="AAA", minutes=[12.0, 12.0, 22.0, 12.0], vacated=[0.0, 0.0, 34.0, 0.0],
                    vacated_usage=[0.0] * 4, current=[True] * 4, prior=_prior(12.0))
        return PlayerState(**(base | over))

    def test_his_minutes_move_with_the_minutes_missing_around_him(self):
        coeffs = _coeffs(situation_slope=0.1)
        state = self._bench()
        role = role_of(state, coeffs)

        assert (role.base, role.weight, role.seen, role.slope) == (14.5, 4.0, 8.5, pytest.approx(0.1))
        # With the star out again he plays 14.5 + 0.1 x (34 - 8.5); with everyone back, less than his average
        assert minutes_for(role, state, 34.0, coeffs) == pytest.approx(17.05)
        assert minutes_for(role, state, 0.0, coeffs) == pytest.approx(13.65)
        # "As in his games so far"
        assert minutes_for(role, state, None, coeffs) == 14.5

    def test_recent_games_count_more_and_the_projection_counts_as_games(self):
        state = self._bench(minutes=[10.0, 10.0, 30.0, 30.0], vacated=[0.0] * 4)
        recent = role_of(state, _coeffs(minutes_half_life=1.0))
        assert recent.base == pytest.approx((10 * 0.125 + 10 * 0.25 + 30 * 0.5 + 30) / 1.875)
        flat = _coeffs(minutes_prior_games=4.0)
        assert minutes_for(role_of(state, flat), state, None, flat) == pytest.approx((20 * 4 + 4 * 12) / 8)

    def test_a_starter_gains_almost_nothing_and_his_own_games_can_speak(self):
        starter = self._bench(minutes=[34.0] * 4, prior=_prior(34.0))
        assert role_of(starter, _coeffs(situation_slope=0.1)).slope == pytest.approx(0.015)

        # Six games in which every vacated minute gave him exactly a quarter of one
        vacated = [0.0, 20.0, 40.0, 0.0, 20.0, 40.0]
        own = self._bench(minutes=[12.0 + v / 4 for v in vacated], vacated=vacated, vacated_usage=[0.0] * 6,
                          current=[True] * 6)
        assert role_of(own, _coeffs(situation_slope=0.1, own_slope_ridge=1e-9)).slope == pytest.approx(0.25)
        # A long ridge keeps the pooled slope
        assert role_of(own, _coeffs(situation_slope=0.1, own_slope_ridge=1e12)).slope == pytest.approx(0.1, abs=1e-6)

    def test_minutes_are_bounded_and_a_player_with_no_game_plays_his_projection(self):
        coeffs = _coeffs(situation_slope=0.13)
        state = self._bench(minutes=[30.0] * 4, vacated=[0.0] * 4)
        assert minutes_for(role_of(state, coeffs), state, 400.0, coeffs) == MAX_MINUTES
        assert minutes_for(role_of(state, coeffs), state, -400.0, coeffs) == 0.0
        waiting = PlayerState(player_id=NEW, team="AAA", prior=_prior(31.0), pre=True)
        assert role_of(waiting, coeffs) is None and minutes_for(None, waiting, 50.0, coeffs) == 31.0

    def test_games_for_another_team_carry_minutes_but_no_situation(self):
        state = self._bench(current=[False, False, True, True])
        assert role_of(state, _coeffs(situation_slope=0.1)).seen == 17.0


BIG = 8


def _with_big(star_games=(0, 1, 3)) -> list[BoxLine]:
    """AAA as `_aaa`, with a 12-minute center off the bench beside the 12-minute guard."""
    lines = _aaa(star_games)
    for g in range(4):
        lines.append(_line(BIG, "AAA", f"a{g}", _day(2 * g), 12.0))
    return lines


# The star and the bench player are guards, the big a center, the starter a forward
WHERE = {STAR: "G", STARTER: "F", BENCH: "G", BIG: "C"}


class TestPositions:
    @pytest.mark.parametrize("a, b, expected", [
        ("G", "G", 1.0), ("G-F", "G", 1.0), ("F-C", "C-F", 0.6), ("G", "F-G", 0.6), ("G", "F", 0.3),
        ("C", "G-F", 0.3), ("G", "C", 0.0), (None, "C", 0.6), (None, None, 0.6), ("", "g", 0.6),
    ])
    def test_overlap_is_closest_for_the_same_first_letter_and_none_for_a_guard_and_a_center(self, a, b, expected):
        assert position_overlap(a, b) == expected == position_overlap(b, a)

    def test_without_a_lift_positions_change_nothing(self):
        plain = build_morning(_with_big(), PRIORS, AHEAD, AS_OF)
        placed = build_morning(_with_big(), PRIORS, AHEAD, AS_OF, positions=Positions(WHERE, 0.0))
        for pid in (BENCH, BIG, STARTER):
            assert placed.players[pid].vacated == plain.players[pid].vacated
        coeffs = _coeffs(situation_slope=0.1)
        assert ({pid: o.missing for pid, o in outlooks(placed, coeffs).items()}
                == {pid: o.missing for pid, o in outlooks(plain, coeffs).items()})

    def test_a_missing_guards_minutes_count_more_for_a_guard_than_for_a_center(self):
        morning = build_morning(_with_big(), PRIORS, AHEAD, AS_OF, positions=Positions(WHERE, 1.0))
        # the star (34 established) sat out the third game: 1 + 1.0 * (1.0 - 0.6) for the guard, 1 - 0.6 for the center
        assert morning.players[BENCH].vacated[2] == pytest.approx(34.0 * 1.4)
        assert morning.players[BIG].vacated[2] == pytest.approx(34.0 * 0.4)
        assert morning.players[STARTER].vacated[2] == pytest.approx(34.0 * 0.7)
        # and so do the minutes expected to be missing while he is ruled out of the next game
        looks = outlooks(morning, _coeffs(situation_slope=0.1), {STAR: Availability(out_next=True)})
        assert looks[BENCH].missing[0] > looks[STARTER].missing[0] > looks[BIG].missing[0]

    def test_a_player_with_no_position_counts_a_vacated_minute_as_one(self):
        morning = build_morning(_with_big(), PRIORS, AHEAD, AS_OF, positions=Positions({STAR: "G"}, 1.0))
        assert morning.players[BIG].vacated[2] == 34.0

    def test_the_lift_is_read_from_the_coefficients_and_bounded(self):
        doc = _coeffs().to_json()
        assert Coefficients.from_json(doc).position_lift == 0.0
        doc["minutes"]["position_lift"] = 0.75
        assert Coefficients.from_json(doc).position_lift == 0.75
        del doc["minutes"]["position_lift"]
        assert Coefficients.from_json(doc).position_lift == 0.0
        doc["minutes"]["position_lift"] = 2.0
        with pytest.raises(ValueError):
            Coefficients.from_json(doc)


class TestNearSlope:
    def test_it_fades_from_the_near_slope_to_the_seasons(self):
        coeffs = _coeffs(situation_slope=0.04, near_slope=0.10, near_half_life=2.0)
        assert game_slope(coeffs, None) == 0.04
        assert game_slope(coeffs, 0) == pytest.approx(0.10)
        assert game_slope(coeffs, 2) == pytest.approx(0.07)
        assert game_slope(coeffs, 40) == pytest.approx(0.04, abs=1e-6)
        # no near slope, or no half-life: the season's for every game
        assert game_slope(_coeffs(situation_slope=0.04), 0) == 0.04
        assert game_slope(replace(coeffs, near_half_life=0.0), 0) == 0.04

    def test_without_it_every_game_reads_the_seasons_slope_exactly(self):
        morning, _days = _fill_in_morning()
        coeffs = _coeffs(situation_slope=0.3, own_slope_ridge=50.0)
        state = morning.players[BENCH]
        role = role_of(state, coeffs)
        assert role.slope_at(0.3) == role.slope
        for game in (None, 0, 3):
            assert minutes_for(role, state, 20.0, coeffs, game=game) == minutes_for(role, state, 20.0, coeffs)

    def test_it_is_read_from_the_coefficients(self):
        doc = _coeffs(situation_slope=0.04).to_json()
        assert "near_slope" not in doc["minutes"]
        assert Coefficients.from_json(doc).near_slope is None
        doc["minutes"] |= {"near_slope": 0.1, "near_half_life": 1.0}
        read = Coefficients.from_json(doc)
        assert (read.near_slope, read.near_half_life) == (0.1, 1.0)
        assert read.to_json()["minutes"]["near_slope"] == 0.1
        doc["minutes"]["near_slope"] = -0.1
        with pytest.raises(ValueError):
            Coefficients.from_json(doc)


class TestNearPriorGames:
    COEFFS = _coeffs(minutes_prior_games=3.0, near_prior_games=0.25, near_prior_half_life=5.0)

    def _hot(self) -> PlayerState:
        """Projected for 12 minutes, playing 20: four games in."""
        return PlayerState(player_id=BENCH, team="AAA", minutes=[20.0] * 4, vacated=[0.0] * 4,
                           vacated_usage=[0.0] * 4, current=[True] * 4, prior=_prior(12.0))

    def test_it_grows_back_from_the_near_weight_to_the_seasons(self):
        coeffs = self.COEFFS
        assert game_prior_games(coeffs, None) == 3.0
        assert game_prior_games(coeffs, 0) == 0.25
        # half of the gap to the season's is closed every five games
        assert game_prior_games(coeffs, 5) == pytest.approx(1.625)
        assert game_prior_games(coeffs, 10) == pytest.approx(2.3125)
        assert game_prior_games(coeffs, 60) == pytest.approx(3.0, abs=1e-3)
        # no near weight, or no half-life: the season's for every game
        assert game_prior_games(_coeffs(minutes_prior_games=3.0), 0) == 3.0
        assert game_prior_games(replace(coeffs, near_prior_half_life=0.0), 0) == 3.0

    def test_the_next_game_leans_on_his_games_and_a_far_one_on_the_projection(self):
        coeffs, state = self.COEFFS, self._hot()
        role = role_of(state, coeffs)
        # four games at 20 against a projection of 12: at a quarter of a game's weight tonight
        assert minutes_for(role, state, None, coeffs, game=0) == pytest.approx((20 * 4 + 0.25 * 12) / 4.25)
        # the season's line is the season's weight, as before
        assert minutes_for(role, state, None, coeffs) == pytest.approx((20 * 4 + 3 * 12) / 7)
        games = [minutes_for(role, state, None, coeffs, game=g) for g in range(60)]
        assert all(a > b for a, b in zip(games, games[1:]))
        assert games[-1] == pytest.approx(minutes_for(role, state, None, coeffs), abs=1e-3)
        # no weight at all: tonight is what he has been playing
        bare = replace(coeffs, near_prior_games=0.0)
        assert minutes_for(role, state, None, bare, game=0) == 20.0

    def test_without_it_every_game_reads_the_seasons_weight_exactly(self):
        coeffs, state = _coeffs(minutes_prior_games=3.0), self._hot()
        role = role_of(state, coeffs)
        for game in (0, 3, 40):
            assert minutes_for(role, state, None, coeffs, game=game) == minutes_for(role, state, None, coeffs)

    def test_the_published_line_moves_toward_his_games_by_the_next_ones_only(self):
        morning, _days = _fill_in_morning()
        season = _coeffs(minutes_prior_games=3.0)
        flat = project(morning, season)[BENCH]
        near = project(morning, replace(season, near_prior_games=0.25, near_prior_half_life=2.0))[BENCH]
        # the bench player is at 18 a game against a projection of 12: every game ahead reads
        # higher, the next one by the most, and the tenth by almost nothing
        moved = [n.minutes - f.minutes for n, f in zip(near.games_ahead, flat.games_ahead)]
        assert all(a > b > 0 for a, b in zip(moved, moved[1:]))
        assert moved[0] > 1.0 and moved[-1] < 0.1
        assert flat.minutes < near.minutes < flat.minutes + moved[0]

    def test_it_is_read_from_the_coefficients(self):
        doc = _coeffs(minutes_prior_games=3.0).to_json()
        assert "near_prior_games" not in doc["minutes"]
        assert Coefficients.from_json(doc).near_prior_games is None
        doc["minutes"] |= {"near_prior_games": 0.25, "near_prior_half_life": 5.0}
        read = Coefficients.from_json(doc)
        assert (read.near_prior_games, read.near_prior_half_life) == (0.25, 5.0)
        assert read.to_json()["minutes"]["near_prior_half_life"] == 5.0
        # no weight at all for the next game is a weight
        doc["minutes"]["near_prior_games"] = 0.0
        assert Coefficients.from_json(doc).to_json()["minutes"]["near_prior_games"] == 0.0
        for key in ("near_prior_games", "near_prior_half_life"):
            bad = json.loads(json.dumps(doc))
            bad["minutes"][key] = -1.0
            with pytest.raises(ValueError):
                Coefficients.from_json(bad)


class TestTheNearMemory:
    """The next game leans on his newest games and a far one on the season's (`Role.recent`), less for a
    regular. The engine's `near_memory_tests` (features, engine/src/model.rs) hold the same cases."""

    SEASON = _coeffs(minutes_prior_games=3.0, minutes_half_life=6.0, situation_slope=0.04, near_slope=0.1, near_half_life=1.0,
                     near_prior_games=0.25, near_prior_half_life=5.0)
    NEAR = replace(SEASON, near_memory=1.5, near_memory_half_life=5.0)

    def _risen(self) -> PlayerState:
        """Eight games at 20 minutes, then two at 30 with a teammate's 12 missing from them."""
        return PlayerState(player_id=BENCH, team="AAA", minutes=[20.0] * 8 + [30.0] * 2, vacated=[0.0] * 8 + [12.0] * 2,
                           vacated_usage=[0.0] * 10, current=[True] * 10, prior=_prior(20.0))

    def _minutes(self, coeffs, missing=None, game=0):
        state = self._risen()
        return minutes_for(role_of(state, coeffs), state, missing, coeffs, game=game)

    def test_the_next_game_leans_on_the_newest_and_a_far_one_on_the_season(self):
        gaps = [self._minutes(self.NEAR, game=g) - self._minutes(self.SEASON, game=g) for g in range(60)]
        assert gaps[0] > 1.0 and all(a > b > 0.0 for a, b in zip(gaps, gaps[1:]))
        assert self._minutes(self.NEAR, game=80) == pytest.approx(self._minutes(self.SEASON, game=80), abs=1e-3)
        # by hand: a memory of a game and a half
        weights = [0.5 ** (j / 1.5) for j in range(10)]
        recent = role_of(self._risen(), self.NEAR).recent(self.NEAR, 0)
        assert recent.weight == pytest.approx(sum(weights))
        assert recent.base == pytest.approx((30.0 * sum(weights[:2]) + 20.0 * sum(weights[2:])) / sum(weights))
        # the season's own minutes, which no game ahead stands for, are as they were
        assert self._minutes(self.NEAR, game=None) == self._minutes(self.SEASON, game=None)

    def test_a_regular_leans_on_them_less(self):
        def gap(regular):
            return self._minutes(replace(self.NEAR, near_memory_regular=regular)) - self._minutes(self.SEASON)

        assert role_of(self._risen(), self.NEAR).usual == pytest.approx(22.5, abs=1.0)
        assert gap(None) > gap(46.0) > gap(30.0) > 0.1
        assert gap(20.0) == pytest.approx(0.0, abs=1e-9)

    def test_the_newest_games_are_read_with_who_was_missing_from_them(self):
        recent = role_of(self._risen(), self.NEAR).recent(self.NEAR, 0)
        assert recent.seen > 6.0 and recent.base > 25.0
        # with the same teammate still out his thirty minutes stand; with him back they are partly his
        assert self._minutes(self.NEAR, missing=0.0) < self._minutes(self.NEAR, missing=12.0)

    def test_whether_he_is_in_the_rotation_tonight_is_read_off_the_newest_games(self):
        coeffs = replace(self.NEAR, role_minutes=(20.0, 30.0), role_shares=(0.5, 1.0))
        role = role_of(self._risen(), coeffs)
        share = BenchShare.of(role.base, role.near.base, coeffs)
        season = play_share(role.base, coeffs)
        assert share.at(0) == play_share(role.near.base, coeffs) > season + 0.1
        assert share.at(5) == pytest.approx((season + share.at(0)) / 2)
        assert BenchShare.of(role.base, None, coeffs).at(0) == season and BenchShare().at(30) == 1.0
        chances = play_chances(0, False, [_day(n) for n in range(1, 30)], 1.0, coeffs, share=share)
        assert chances == [pytest.approx(0.9 * share.at(i)) for i in range(29)]

    def test_a_near_memory_as_long_as_the_seasons_changes_nothing(self):
        same = replace(self.SEASON, near_memory=6.0, near_memory_half_life=5.0)
        for game in (0, 3, 30):
            assert self._minutes(same, 8.0, game) == pytest.approx(self._minutes(self.SEASON, 8.0, game))
        # and with no half-life to fade by there is none
        assert role_of(self._risen(), replace(self.NEAR, near_memory_half_life=0.0)).near is None

    def test_it_is_read_from_the_coefficients(self):
        doc = self.SEASON.to_json()
        assert "near_memory" not in doc["minutes"] and Coefficients.from_json(doc).near_memory is None
        doc["minutes"] |= {"near_memory": 1.5, "near_memory_half_life": 5.0}
        read = Coefficients.from_json(doc)
        assert (read.near_memory, read.near_memory_half_life, read.near_memory_regular) == (1.5, 5.0, None)
        assert "near_memory_regular" not in read.to_json()["minutes"]
        doc["minutes"]["near_memory_regular"] = 50.0
        assert Coefficients.from_json(doc).to_json()["minutes"] == doc["minutes"]
        for key, bad in (("near_memory", 0.0), ("near_memory_half_life", -1.0), ("near_memory_regular", 0.0)):
            with pytest.raises(ValueError, match=key):
                Coefficients.from_json(doc | {"minutes": doc["minutes"] | {key: bad}})


class TestTheSecondNight:
    """The second night of a back-to-back: who sits it (`second_night_share`), which games are one
    (`second_nights`) and what the morning knows of his own (`PlayerState.nights`). The engine's
    `second_night_tests` (features, engine/src/model.rs) hold the same cases."""

    BLOCK = dict(second_minutes=(10.0, 20.0, 34.0), second_shares=(1.1, 1.0, 0.9), second_age=0.1, second_out=0.05,
                 second_own=10.0)
    COEFFS = _coeffs(**BLOCK)

    def _share(self, minutes, *, lean=1.0, age=27.0, out=False, nights=(0, 0)) -> float:
        return second_night_share(minutes, lean, age, out, nights, self.COEFFS)

    def test_a_game_the_day_after_the_teams_last_one_is_a_second_night(self):
        days = [_day(9), _day(11), _day(12), _day(14)]
        assert second_nights(days, _day(8)) == [True, False, True, False]
        assert second_nights(days, _day(7)) == [False, False, True, False]
        assert second_nights(days, None) == [False, False, True, False] and second_nights([], _day(8)) == []

    def test_it_falls_with_his_minutes_and_his_age_and_while_he_is_out(self):
        assert [self._share(m) for m in (5.0, 10.0, 15.0, 27.0, 34.0, 40.0)] == pytest.approx([1.1, 1.1, 1.05, 0.95, 0.9, 0.9])
        assert self._share(34.0, age=37.0) == pytest.approx(0.8) and self._share(34.0, age=22.0) == pytest.approx(0.95)
        # half of it for a man who plays half of a regular's minutes, and none for an age nobody knows
        assert self._share(10.0, age=37.0) == pytest.approx(1.05) and self._share(34.0, age=None) == pytest.approx(0.9)
        assert self._share(34.0, out=True) == pytest.approx(0.85)
        # no minutes to read, or coefficients that hold none of it: a night like any other
        assert self._share(None) == second_night_share(34.0, 1.0, 40.0, True, (5, 0), _coeffs()) == 1.0

    def test_his_own_second_nights_move_it_against_how_often_he_plays_at_all(self):
        # ten of his own count as much as everyone's: he sat them all, played them all, or played as many as any other game
        assert self._share(34.0, nights=(10, 0)) == pytest.approx(9.0 / 19.0)
        assert self._share(34.0, nights=(10, 10)) == pytest.approx(1.0)
        assert self._share(20.0, nights=(10, 9)) == pytest.approx(1.0)
        # a man who misses four games in ten anyway is not read as resting for missing four second nights
        assert self._share(20.0, lean=0.6 / 0.9, nights=(10, 6)) == pytest.approx(1.0)

    def test_it_holds_for_the_curve_and_a_return_date_and_not_for_what_a_report_has_said(self):
        days = [_day(9), _day(11), _day(12)]
        second = [True, False, True]
        said = _coeffs(cleared=(0.98,) * PRE_DEBUT)

        def chances(coeffs=self.COEFFS, **over):
            return play_chances(0, False, days, 1.0, coeffs, as_of=_day(9), second=second, night=0.8, **over)

        assert chances() == pytest.approx([0.72, 0.9, 0.72])
        assert chances(said, word=Word(filed=True)) == pytest.approx([0.98, 0.9, 0.72])
        assert chances(status=((_day(12), 0.5),)) == pytest.approx([0.72, 0.9, 0.5])
        back = Availability(out_now=True, return_date=_day(11))
        assert chances(known=back) == pytest.approx([0.0, 0.8, 0.64])
        # a bench player's better night is still no certainty
        assert play_chances(0, False, days, 1.0, self.COEFFS, second=second, night=1.3)[0] == 0.99

    def _lines(self, *second_nights_played: bool) -> list[BoxLine]:
        """AAA plays back-to-backs, a day off after each: the star plays every first night."""
        lines = []
        for g in range(2 * len(second_nights_played)):
            day = _day(3 * (g // 2) + g % 2)
            if g % 2 == 0 or second_nights_played[g // 2]:
                lines.append(_line(STAR, "AAA", f"a{g}", day, 34.0))
            lines.append(_line(STARTER, "AAA", f"a{g}", day, 30.0))
        return lines

    def test_the_morning_counts_the_second_nights_he_had_and_played(self):
        lines = self._lines(True, False, False)
        morning = build_morning(lines, PRIORS, AHEAD, AS_OF)
        assert morning.players[STAR].nights == (3, 1) and morning.players[STARTER].nights == (3, 3)
        assert morning.last == {"AAA": _day(7)}
        # one he missed the first night of, or whose second is still to come, is not his
        skipped = [l for l in lines if (l.player_id, l.game_id) != (STAR, "a0")]
        assert build_morning(skipped, PRIORS, AHEAD, AS_OF).players[STAR].nights == (2, 0)
        assert build_morning(lines, PRIORS, AHEAD, _day(7)).players[STAR].nights == (2, 1)

    def test_a_player_traded_after_the_first_night_had_no_second(self):
        lines = self._lines(True, True) + [_line(MOVED, "AAA", "a0", _day(0), 26.0)]
        lines += [_line(STAR + 50, "BBB", f"b{g}", _day(2 * g + 1), 30.0) for g in range(3)]
        lines.append(_line(MOVED, "BBB", "b2", _day(5), 26.0))
        assert build_morning(lines, PRIORS, AHEAD | {"BBB": AHEAD["AAA"]}, AS_OF).players[MOVED].nights == (0, 0)
        # and one traded since his last game, a first night, has none on his old team's
        gone = [l for l in lines if l.team == "BBB" or l.player_id != STARTER or l.game_id == "a0"]
        assert build_morning(gone, PRIORS, AHEAD, AS_OF, teams={STARTER: "BBB"}).players[STARTER].nights == (0, 0)

    def test_the_outlook_reads_it_for_him_and_for_the_teammates_who_may_sit(self):
        ahead = {"AAA": [_day(8), _day(10), _day(11)]}
        morning = build_morning(self._lines(True, False, False), PRIORS, ahead, AS_OF)
        plain, looks = outlooks(morning, _coeffs()), outlooks(morning, self.COEFFS)
        share = second_night_share(34.0, 1.0, None, True, (3, 1), self.COEFFS)
        # the star sat last night, and tonight and the 11th follow a game
        assert looks[STAR].chances == pytest.approx([plain[STAR].chances[0] * share, plain[STAR].chances[1],
                                                     plain[STAR].chances[2] * share])
        # more of his minutes are expected to be missing for the starter on those nights than on the other
        more = [a - b for a, b in zip(looks[STARTER].missing, plain[STARTER].missing)]
        assert more[0] > more[1] and more[2] > more[1]

    def test_a_player_ruled_out_tonight_is_out_for_the_second_nights_after_it(self):
        ahead = {"AAA": [_day(8), _day(9)]}
        morning = build_morning(self._lines(True, True, True), PRIORS, ahead, AS_OF)

        def tomorrow(known, coeffs):
            return outlooks(morning, coeffs, known)[STAR].chances[1]

        for known, out in (({}, False), ({STAR: Availability(out_next=True)}, True)):
            share = second_night_share(34.0, 1.0, None, out, (3, 3), self.COEFFS)
            assert tomorrow(known, self.COEFFS) == pytest.approx(tomorrow(known, _coeffs()) * share)


class TestComingBack:
    """At 28 minutes and up a player is short of a tenth of them after one game missed and three
    tenths after many; at 12, of two tenths and four. Half of the way is gone every two games more."""

    RAMP = dict(return_minutes=(12.0, 28.0), return_one=(0.2, 0.1), return_long=(0.4, 0.3), return_half_life=2.0,
                return_fade=0.5, debut_short=(0.5, 0.3), debut_fade=0.8)
    COEFFS = _coeffs(**RAMP)

    def _state(self, minutes=30.0, **over) -> PlayerState:
        return PlayerState(**(dict(player_id=STAR, team="AAA", minutes=[minutes] * 6, vacated=[0.0] * 6,
                                   vacated_usage=[0.0] * 6, current=[True] * 6, prior=_prior(minutes)) | over))

    def _ramp(self, state, chances, missed, again=1.0, coeffs=None):
        coeffs = coeffs or self.COEFFS
        return return_ramp(state, role_of(state, coeffs), chances, missed, again, coeffs)

    def test_a_longer_absence_costs_more_and_a_bench_player_more_than_a_starter(self):
        def depth(minutes, missed):
            return return_depth(minutes, missed, False, self.COEFFS)

        assert depth(34.0, 1) == pytest.approx(0.1) and depth(8.0, 1) == pytest.approx(0.2)
        assert depth(34.0, 3) == pytest.approx(0.2) and depth(34.0, 5) == pytest.approx(0.25)
        assert depth(34.0, 60) == pytest.approx(0.3) and depth(20.0, 1) == pytest.approx(0.15)
        assert depth(34.0, 0) == 0.0
        # a season's first game does not count the games missed
        assert return_depth(34.0, 1, True, self.COEFFS) == return_depth(34.0, 40, True, self.COEFFS) == 0.3
        assert return_depth(34.0, 5, False, _coeffs()) == 0.0

    def test_the_morning_knows_his_latest_absence_and_the_games_since(self):
        def star(games):
            return build_morning(_aaa(star_games=games), PRIORS, AHEAD, AS_OF).players[STAR]

        assert (star((0, 1, 3)).gap, star((0, 1, 3)).back) == (1, 1)
        assert (star((0, 3)).gap, star((0, 3)).back) == (2, 1)
        assert (star((0, 2, 3)).gap, star((0, 2, 3)).back) == (1, 2)
        assert (star((0, 1, 2, 3)).gap, star((0, 1, 2, 3)).back) == (0, 0)
        # out this morning, he has not come back; and a season's late start is not an absence he came back from
        assert (star((0, 1)).gap, star((0, 1)).streak) == (0, 2)
        assert star((1, 2, 3)).gap == 0

    def test_a_traded_players_absence_is_his_old_teams(self):
        lines = _aaa(star_games=(0, 1, 2, 3)) + [_line(MOVED, "AAA", "a0", _day(0), 26.0)]
        lines += [_line(STAR + 50, "BBB", f"b{g}", _day(2 * g + 1), 30.0) for g in range(4)]
        lines.append(_line(MOVED, "BBB", "b2", _day(5), 26.0))
        moved = build_morning(lines, PRIORS, AHEAD | {"BBB": AHEAD["AAA"]}, AS_OF).players[MOVED]
        assert (moved.team, moved.gap, moved.back, moved.streak) == ("BBB", 2, 1, 1)

    def test_who_is_out_and_for_how_many_games(self):
        assert games_missed(0, False) is None and games_missed(0, False, Availability()) is None
        assert games_missed(3, False) == 3 and games_missed(3, False, Availability(out_next=True)) == 3
        assert games_missed(0, False, Availability(out_next=True)) == 0
        assert games_missed(0, False, Availability(out_now=True)) == 1
        assert games_missed(0, True) == 0 and games_missed(12, True) == 12

    def test_a_player_who_is_back_has_what_is_left_of_his_absence(self):
        # three missed, 0.2 off his first game, and he has played it
        state = self._state(gap=3, back=1)
        assert self._ramp(state, [1.0] * 3, None) == pytest.approx([0.1, 0.05, 0.025])
        # as sure as not to sit tonight: half the time he is as short in the next one
        assert self._ramp(state, [0.5, 1.0], None) == pytest.approx([0.1, 0.075])
        assert self._ramp(self._state(), [0.9] * 3, None) == [0.0] * 3

    def test_out_until_a_known_day_the_ramp_starts_on_it(self):
        # one missed, out two more: the first game back comes after three, and he plays every one from it
        # and the games before it, which he cannot play, are short of nothing
        assert self._ramp(self._state(streak=1), [0.0, 0.0, 1.0, 1.0, 1.0], 1) == pytest.approx([0.0, 0.0, 0.2, 0.1, 0.05])

    def test_not_knowing_the_day_each_game_is_short_by_how_likely_it_is_his_first(self):
        # even money to be back tonight after one missed (0.1 off), three in four by the next (two missed: 0.1586)
        short = self._ramp(self._state(streak=1), [0.5, 0.75], 1)
        two = 0.3 - 0.2 * 0.5 ** 0.5
        assert short == pytest.approx([0.1, (0.25 * two + 0.5 * 0.1 * 0.5) / 0.75])

    def test_a_game_he_sits_out_once_back_leaves_what_he_is_short_of(self):
        # back tonight for certain and playing half of the games after: half the time the next one is still his second
        short = self._ramp(self._state(streak=1), [1.0, 0.5, 0.5], 1, again=0.5)
        assert short == pytest.approx([0.1, 0.05, 0.5 * 0.05 + 0.5 * 0.025])

    def test_a_game_he_is_ruled_out_of_leaves_what_he_is_short_of(self):
        first = self._ramp(self._state(streak=1), [1.0], 1)[0]
        assert self._ramp(self._state(streak=1), [1.0, 0.0, 1.0], 1) == pytest.approx([first, 0.0, first * 0.5])
        # and one who came back before today
        assert self._ramp(self._state(gap=3, back=1), [1.0, 0.0, 1.0], None) == pytest.approx([0.1, 0.0, 0.05])

    def test_a_game_a_status_makes_unlikely_wears_off_that_much_less(self):
        # back tonight for certain and then even money for a game a player who is back would play
        first = self._ramp(self._state(streak=1), [1.0], 1)[0]
        assert self._ramp(self._state(streak=1), [1.0, 0.5, 1.0], 1) == pytest.approx([first, first * 0.5, first * 0.375])

    def test_a_season_not_begun_has_a_ramp_of_its_own(self):
        waiting = PlayerState(player_id=LATE, team="AAA", prior=_prior(28.0), pre=True, streak=4)
        assert self._ramp(waiting, [0.0, 1.0, 1.0], 4)[1:] == pytest.approx([0.3, 0.24])
        # opening night itself is nobody's return
        opening = replace(waiting, streak=0)
        assert self._ramp(opening, [1.0, 1.0], 0) == [0.0, 0.0]

    def test_the_line_is_shorter_by_it_and_says_so(self):
        morning, days = _fill_in_morning()
        known = {STAR: Availability(out_next=True, return_date=days[2])}
        flat, ramp = project(morning, _coeffs(), known), project(morning, self.COEFFS, known)
        short = [1 - r.minutes / f.minutes for f, r in zip(flat[STAR].games_ahead, ramp[STAR].games_ahead)]
        assert short[:2] == [0.0, 0.0] and short[2] > short[3] > short[4] > 0 and short[-1] < 0.01
        # out of the next two and then on the ramp: the two are one run of the timeline still
        assert ramp[STAR].timeline()[0][:4] == [days[0].isoformat(), days[1].isoformat(), 2, 0.0]
        assert ramp[STAR].per_game["pts"] < flat[STAR].per_game["pts"] and ramp[STAR].games == flat[STAR].games
        # nobody else's line moves, and a file without a ramp has every line as it was
        assert ramp[BENCH] == flat[BENCH]

    def test_a_player_nothing_speaks_of_is_short_tonight_by_the_games_he_has_missed(self):
        morning, _days = _fill_in_morning()
        # out four games, with a tenth of a chance to be back tonight: then it is his first
        tonight = project(morning, self.COEFFS)[STAR].games_ahead[0]
        assert tonight.chance == pytest.approx(0.1)
        assert tonight.minutes == pytest.approx(34.0 * (1 - 0.3 + 0.2 * 0.5 ** 1.5))

    def test_a_note_on_his_minutes_goes_before_it(self):
        morning, days = _fill_in_morning()
        known = {STAR: Availability(out_next=True, return_date=days[1])}
        noted = project(morning, self.COEFFS, known, {STAR: RoleNote(1, "role", minutes=20.0, until_date=days[1])})[STAR]
        assert noted.games_ahead[1].minutes == 20.0 and 20.0 < noted.games_ahead[2].minutes < 34.0

    def test_a_player_with_no_game_left_keeps_his_line_as_it_stands(self):
        assert self._ramp(self._state(streak=9), [0.0, 0.0], 9) == [0.0, 0.0]
        morning, _days = _fill_in_morning()
        gone = {STAR: Availability(out_for_season=True)}
        assert project(morning, self.COEFFS, gone)[STAR].minutes == project(morning, _coeffs(), gone)[STAR].minutes

    def test_it_is_read_from_the_coefficients(self):
        doc = json.loads(json.dumps(self.COEFFS.to_json()))
        assert replace(Coefficients.from_json(doc), plays=(), played_once_back=()) == replace(
            self.COEFFS, plays=(), played_once_back=())
        assert "return" not in _coeffs().to_json()["minutes"]
        assert Coefficients.from_json(_coeffs().to_json()).return_minutes == ()
        for key, bad in (("minutes", [28.0, 12.0]), ("one", [0.2]), ("long", [0.4, 1.0]), ("debut", [-0.1, 0.3]),
                         ("half_life", 0.0), ("fade", 1.0), ("debut_fade", -0.1)):
            broken = json.loads(json.dumps(doc))
            broken["minutes"]["return"][key] = bad
            with pytest.raises(ValueError):
                Coefficients.from_json(broken)

    def test_the_committed_ramp_takes_more_off_the_longer_he_was_out(self):
        coeffs = Coefficients.from_json(json.loads(COEFFICIENTS_PATH.read_text()))
        for minutes in (10.0, 20.0, 34.0):
            depths = [return_depth(minutes, missed, False, coeffs) for missed in (1, 3, 8, 30)]
            assert 0.0 <= depths[0] < depths[1] < depths[2] < depths[3] < return_depth(minutes, 8, True, coeffs)


class TestSkill:
    def test_with_no_game_his_line_is_the_projections_per_minute(self):
        state = PlayerState(player_id=1, team="AAA", totals={k: 0.0 for k in LINE_KEYS} | {"min": 0.0},
                            prior=_prior(30.0, 70.0))
        rates = rates_of(state, _coeffs())

        for k in ("reb", "ast", "stl", "blk", "tov", "fga", "fg3a", "fta"):
            assert rates[k] == pytest.approx(PER_MINUTE[k])
        # The percentages start a little toward the league's: fifty attempts of it
        made, tried = 0.18 * 2100, 0.34 * 2100
        assert rates["fgm"] - rates["fg3m"] == pytest.approx(0.34 * (made + 26.0) / (tried + 50.0))
        assert rates["pts"] == pytest.approx(2 * (rates["fgm"] - rates["fg3m"]) + 3 * rates["fg3m"] + rates["ftm"])

    def test_each_stat_leans_on_this_season_by_its_own_weight(self):
        hot = {k: v * (2.0 if k in ("reb", "stl") else 1.0) for k, v in PER_MINUTE.items()}
        state = PlayerState(player_id=1, team="AAA", prior=_prior(30.0, 70.0),
                            totals={k: v * 400.0 for k, v in hot.items()} | {"min": 400.0})
        weights = _coeffs().prior_weights | {"reb": 400.0, "stl": 1200.0}
        rates = rates_of(state, _coeffs(prior_weights=weights))

        # 400 minutes played: halfway to this season's rebounds, a quarter of the way to its steals
        assert rates["reb"] == pytest.approx(0.2 * 1.5)
        assert rates["stl"] == pytest.approx(0.03 * 1.25)
        assert rates["ast"] == pytest.approx(0.15)

    def test_a_young_player_grows_during_the_season_in_everything_but_turnovers(self):
        coeffs = _coeffs(development={"u22": 0.06, "u24": 0.04})
        base = PlayerState(player_id=1, team="AAA", totals={k: 0.0 for k in LINE_KEYS} | {"min": 0.0},
                           prior=_prior(30.0, 70.0))
        young = rates_of(replace(base, age=21.0), coeffs)
        assert young["reb"] == pytest.approx(0.2 * 1.06) and young["tov"] == pytest.approx(0.06)
        assert [development_of(age, coeffs.development) for age in (21.0, 22.0, 23.5, 24.0, 27.0, None)] == [
            1.06, 1.06, 1.04, 1.04, 1.0, 1.0]

    def test_a_player_nothing_projects_starts_from_the_pool(self):
        generic = {k: v * 1000.0 for k, v in PER_MINUTE.items()} | {"min": 1000.0, "fg2m": 180.0, "fg2a": 340.0}
        state = PlayerState(player_id=9, team="AAA", totals={k: 0.0 for k in LINE_KEYS} | {"min": 0.0})
        assert rates_of(state, _coeffs(), generic)["ast"] == pytest.approx(0.15)


class TestNearRates:
    """What he does per minute now, against the season's."""

    # a league short of its projections by a tenth in rebounds and by a fifth in threes made
    SHORT = PER_MINUTE | {"reb": 0.18, "fg3m": 0.048}

    def _coeffs(self, **over) -> Coefficients:
        return _coeffs(**({"near_rates_half_life": 7.0} | over))

    def _morning(self, per_minute=None, ages=None):
        lines = [replace(l, stats={k: v * l.minutes for k, v in (per_minute or self.SHORT).items()}) for l in _aaa()]
        return build_morning(lines, PRIORS, AHEAD, AS_OF, ages=ages)

    def test_the_level_is_the_leagues_season_against_its_projections(self):
        level = league_level(self._morning(), self._coeffs())
        assert level.as_of == AS_OF
        assert level.of["reb"] == pytest.approx(0.9)
        for k in ("ast", "stl", "blk", "tov", "fga", "fg3a", "fta"):
            assert level.of[k] == pytest.approx(1.0)
        # a percentage is against the one its projection gives, which starts a little toward the league's
        attempts = {pid: 0.16 * _prior(m).minutes * 70.0 for pid, m in ((STAR, 34.0), (STARTER, 30.0), (BENCH, 12.0))}
        minutes = {STAR: 102.0, STARTER: 120.0, BENCH: 58.0}
        due = sum(0.16 * minutes[p] * (0.375 * a + 50 * 0.355) / (a + 50) for p, a in attempts.items())
        assert level.of["fg3"] == pytest.approx(0.048 * 280.0 / due)
        assert level.of["fg2"] < 1.1 and level.of["ft"] == pytest.approx(1.0, abs=0.02)

    def test_the_first_nights_move_it_less(self):
        # 280 minutes played: against as many the level counts half
        level = league_level(self._morning(), self._coeffs(near_level_minutes=280.0))
        assert level.of["reb"] == pytest.approx(0.95)
        opening = build_morning([], PRIORS, AHEAD, D, teams={p: "AAA" for p in PRIORS})
        assert set(league_level(opening, self._coeffs()).of.values()) == {1.0}

    def test_a_player_nothing_projects_is_no_part_of_it(self):
        with_him = self._morning()
        with_him.players[NEW] = PlayerState(player_id=NEW, team="AAA", minutes=[30.0], vacated=[0.0], vacated_usage=[0.0],
                                            current=[True], totals={k: 30.0 for k in LINE_KEYS} | {"min": 30.0})
        assert league_level(with_him, self._coeffs()) == league_level(self._morning(), self._coeffs())

    def test_the_level_moves_the_projections_part_and_not_his_games(self):
        coeffs = self._coeffs()
        state = PlayerState(player_id=1, team="AAA", prior=_prior(30.0, 70.0),
                            totals={k: v * 400.0 for k, v in PER_MINUTE.items()} | {"min": 400.0})
        level = Level(AS_OF, {k: 1.0 for k in (*VOLUME_KEYS, "fg2", "fg3", "ft")} | {"reb": 0.9, "ft": 1.5})
        season, near = rates_of(state, coeffs), rates_of(state, coeffs, level=level)
        # 400 minutes played at 400 minutes' weight: half of him is the projection, a tenth lower
        assert season["reb"] == pytest.approx(0.2) and near["reb"] == pytest.approx(0.19)
        assert near["ast"] == season["ast"] and near["blk"] == season["blk"]
        # nobody is projected to make more than all of them
        assert near["ftm"] <= near["fta"]

    def test_a_three_is_still_a_shot_at_any_level(self):
        # nearly every shot he is projected for is a three, and the league takes more of those than
        # projected and no more shots
        prior = replace(_prior(30.0, 70.0), per_game=_prior(30.0, 70.0).per_game | {"fgm": 3.7, "fga": 10.0, "fg3m": 3.4, "fg3a": 9.5})
        state = PlayerState(player_id=1, team="AAA", prior=prior, totals={k: 0.0 for k in LINE_KEYS} | {"min": 0.0})
        level = {k: 1.0 for k in (*VOLUME_KEYS, "fg2", "fg3", "ft")}
        near = rates_of(state, self._coeffs(), level=Level(AS_OF, level | {"fg3a": 1.1}))
        assert near["fg3a"] == near["fga"] == pytest.approx(1 / 3)
        assert near["fgm"] == pytest.approx(near["fg3m"])
        as_projected = rates_of(state, self._coeffs(), level=Level(AS_OF, level))
        assert as_projected["fg3a"] == pytest.approx(9.5 / 30) and as_projected == rates_of(state, self._coeffs())

    def test_without_a_level_a_projection_is_read_as_it_always_was(self):
        # more makes than attempts, which no projection should have: the season's rates do not mend it
        prior = replace(_prior(30.0, 70.0), per_game=_prior(30.0, 70.0).per_game | {"ftm": 8.0, "fta": 4.0})
        state = PlayerState(player_id=1, team="AAA", prior=prior, totals={k: 0.0 for k in LINE_KEYS} | {"min": 0.0})
        level = Level(AS_OF, {k: 1.0 for k in (*VOLUME_KEYS, "fg2", "fg3", "ft")})
        assert rates_of(state, self._coeffs())["ftm"] > rates_of(state, self._coeffs())["fta"]
        near = rates_of(state, self._coeffs(), level=level)
        assert near["ftm"] == near["fta"]

    def test_a_young_player_has_tonights_growth_and_the_seasons_later(self):
        coeffs = self._coeffs(development={"u22": 0.06, "u24": 0.04}, near_development={"u22": 0.01})
        morning = self._morning(PER_MINUTE, ages={STAR: 21.0, STARTER: 23.0, BENCH: 30.0})
        out = project(morning, coeffs)
        for pid, tonight, later in ((STAR, 1.01, 1.06), (STARTER, 1.0, 1.04), (BENCH, 1.0, 1.0)):
            assert out[pid].near.rates["reb"] == pytest.approx(0.2 * tonight)
            assert out[pid].rates["reb"] == pytest.approx(0.2 * later)
            assert out[pid].near.rates["tov"] == pytest.approx(out[pid].rates["tov"])

    def test_a_game_reads_the_near_rates_today_and_the_seasons_far_from_it(self):
        out = project(self._morning(), self._coeffs())[STARTER]
        assert out.rates_on(AS_OF) == pytest.approx(out.near.rates)
        halfway = out.rates_on(AS_OF + timedelta(days=7))
        for k in LINE_KEYS:
            assert halfway[k] == pytest.approx((out.near.rates[k] + out.rates[k]) / 2)
        assert out.rates_on(AS_OF + timedelta(days=140)) == pytest.approx(out.rates, abs=1e-6)
        # a day before the morning (a snapshot read late) is the morning's
        assert out.rates_on(AS_OF - timedelta(days=1)) == pytest.approx(out.near.rates)
        # and the line published is the games' own, each on its day
        first = out.game_line(out.games_ahead[0])
        assert first["reb"] == pytest.approx(out.near.rates["reb"] * out.games_ahead[0].minutes)
        assert first["reb"] < out.per_game["reb"] < out.rates["reb"] * out.minutes

    def test_without_them_every_game_reads_the_seasons_exactly(self):
        morning = self._morning(ages={STAR: 21.0})
        coeffs = _coeffs(development={"u22": 0.06})
        assert league_level(morning, coeffs) is None
        out = project(morning, coeffs)[STAR]
        assert out.near is None and out.rates_on(AS_OF) == out.rates

    def test_the_row_carries_both(self):
        coeffs = self._coeffs()
        inputs = SimpleNamespace(season="2026-27", as_of=AS_OF, status_table=None, prior_source="cv")
        near = row_of(project(self._morning(), coeffs)[STARTER], inputs, coeffs, None)["raw"]
        assert near["near"]["half_life_days"] == 7.0 and set(near["near"]["rates"]) == set(LINE_KEYS)
        assert near["near"]["rates"]["reb"] == round(near["near"]["rates"]["reb"], RATE_DECIMALS) < near["rates"]["reb"]
        bare = row_of(project(self._morning(), _coeffs())[STARTER], inputs, _coeffs(), None)["raw"]
        assert "near" not in bare and bare["rates"] == near["rates"]

    def test_they_are_read_from_the_coefficients(self):
        doc = _coeffs().to_json()
        assert "near_rates" not in doc and Coefficients.from_json(doc).near_rates_half_life == 0.0
        doc["near_rates"] = {"development": {"u22": 0.01}, "level_minutes": 5000.0, "half_life_days": 7.0}
        read = Coefficients.from_json(doc)
        assert (read.near_development, read.near_level_minutes, read.near_rates_half_life) == ({"u22": 0.01}, 5000.0, 7.0)
        assert read.to_json()["near_rates"] == doc["near_rates"]
        for key, bad in (("development", {"u22": -1.0}), ("development", {"u22": float("nan")}), ("level_minutes", -1.0),
                         ("level_minutes", float("inf")), ("half_life_days", -7.0), ("half_life_days", float("nan"))):
            with pytest.raises(ValueError):
                Coefficients.from_json(doc | {"near_rates": doc["near_rates"] | {key: bad}})


def _fill_in_morning():
    """AAA after eight games: the star played four and has missed four, and the
    bench player's minutes doubled while he was out."""
    lines = []
    for g in range(8):
        day, game = _day(2 * g), f"a{g}"
        if g < 4:
            lines.append(_line(STAR, "AAA", game, day, 34.0))
        lines.append(_line(STARTER, "AAA", game, day, 30.0))
        lines.append(_line(BENCH, "AAA", game, day, 12.0 if g < 4 else 24.0))
    ahead = {"AAA": [_day(16 + 2 * i) for i in range(10)]}
    return build_morning(lines, PRIORS, ahead, _day(16)), ahead["AAA"]


class TestTheProjection:
    COEFFS = _coeffs(situation_slope=0.3, usage_slope=0.01)

    def test_a_fill_ins_line_is_the_big_one_until_the_starter_is_back(self):
        morning, days = _fill_in_morning()
        back = days[4]
        out = project(morning, self.COEFFS, {STAR: Availability(out_next=True, return_date=back)})

        star, bench = out[STAR], out[BENCH]
        assert [g.chance for g in star.games_ahead] == [0.0] * 4 + [0.8] * 6
        assert star.games == pytest.approx(4.8) and star.parts["known"]["return_date"] == back.isoformat()
        # The bench player: more minutes and a larger share of the offense in the four games before
        before, after = bench.games_ahead[:4], bench.games_ahead[4:]
        assert {round(g.minutes, 6) for g in before} == {round(before[0].minutes, 6)}
        assert before[0].minutes > after[0].minutes + 5 and before[0].usage > after[0].usage
        # 34 minutes come back four nights in five: 0.3 x 34 x 0.8 fewer for him
        assert before[0].minutes - after[0].minutes == pytest.approx(0.3 * 34.0 * 0.8)
        assert [(run[2], run[3]) for run in bench.timeline()] == [(4, 0.9), (6, 0.9)]
        assert bench.timeline()[0][:2] == [days[0].isoformat(), days[3].isoformat()]

    def test_any_window_is_priced_from_the_games_in_it(self):
        morning, days = _fill_in_morning()
        out = project(morning, self.COEFFS, {STAR: Availability(out_next=True, return_date=days[4])})
        star, bench = out[STAR], out[BENCH]

        # This week the star is worth nothing, and the season is his games times his line
        assert star.window(days[0], days[3]) == (0.0, {k: 0.0 for k in LINE_KEYS})
        games, totals = star.window(days[0], days[-1])
        assert games == pytest.approx(star.games)
        for k in LINE_KEYS:
            assert totals[k] == pytest.approx(star.per_game[k] * star.games)
        # The fill-in is worth more a game this week than over the rest of the season
        week_games, week = bench.window(days[0], days[3])
        assert week_games == pytest.approx(3.6)
        assert week["pts"] / week_games > bench.per_game["pts"] > bench.window(days[4], days[-1])[1]["pts"] / 5.4
        assert bench.line().keys() == set(LINE_KEYS) | {"min"} and bench.line()["min"] == round(bench.minutes, 2)

    def test_a_league_where_nothing_changed_expects_what_it_has_seen(self):
        lines = []
        for team, base in (("AAA", 0), ("BBB", 100)):
            for g in range(6):
                for i, minutes in enumerate((34.0, 30.0, 26.0, 12.0)):
                    lines.append(_line(base + i, team, f"{team}{g}", _day(2 * g), minutes))
        priors = {base + i: _prior(m) for base in (0, 100) for i, m in enumerate((34.0, 30.0, 26.0, 12.0))}
        ahead = {team: [_day(12 + 2 * i) for i in range(8)] for team in ("AAA", "BBB")}
        morning = build_morning(lines, priors, ahead, _day(12))

        looks = outlooks(morning, _coeffs())
        # Nobody has missed a game, and one in ten will: across the league that gap is the drift, taken out
        gaps = [look.average(look.missing) for look in looks.values()]
        assert sum(gaps) / len(gaps) == pytest.approx(0.0, abs=1e-9)
        out = project(morning, _coeffs(situation_slope=0.1))
        assert out[3].minutes == pytest.approx(12.0, abs=0.5) and out[0].games == pytest.approx(7.2)

    def test_the_near_slope_moves_the_next_games_and_fades_to_the_seasons(self):
        morning, days = _fill_in_morning()
        known = {STAR: Availability(out_next=True, return_date=days[4])}
        flat = project(morning, self.COEFFS, known)[BENCH]
        near = project(morning, replace(self.COEFFS, near_slope=0.6, near_half_life=1.0), known)[BENCH]
        moved = [n.minutes - f.minutes for n, f in zip(near.games_ahead, flat.games_ahead)]
        # the star out next game and back from the fifth: the fill-in's gain is twice as steep
        # tonight, then its extra halves each game; from his return it is the drop that is steeper
        assert moved[0] > moved[1] > moved[2] > moved[3] > 0
        # the slope's extra over the season's is 0.3, 0.15, 0.075 ...: with the star out alike in all four
        assert moved[1] == pytest.approx(moved[0] / 2) and moved[2] == pytest.approx(moved[0] / 4)
        assert all(m < 0 for m in moved[4:]) and abs(moved[-1]) < abs(moved[4])

    def test_a_season_written_off_is_no_games_and_still_a_line(self):
        morning, days = _fill_in_morning()
        out = project(morning, self.COEFFS, {STAR: Availability(out_for_season=True)})
        assert out[STAR].games == 0.0 and out[STAR].per_game["pts"] > 15 and out[STAR].minutes > 30
        assert out[STAR].parts["known"]["out_for_season"] is True
        # The fill-in keeps the big line all the way
        assert len(out[BENCH].timeline()) == 1

    def test_a_team_with_no_game_left_keeps_his_line_as_it_stands(self):
        lines = _aaa()
        out = project(build_morning(lines, PRIORS, {"AAA": []}, AS_OF), _coeffs())
        assert out[STARTER].games == 0.0 and out[STARTER].games_ahead == []
        assert out[STARTER].minutes == 30.0 and out[STARTER].per_game["reb"] == pytest.approx(6.0)


class TestTheTimeline:
    def test_alike_games_are_one_run_and_a_change_starts_another(self):
        games = [GameAhead(_day(i), 0.9 if i < 3 else 0.5, 30.0 + 0.1 * i, 1.0) for i in range(6)]
        assert compress(games) == [
            [_day(0).isoformat(), _day(2).isoformat(), 3, 0.9, 30.1, 1.0],
            [_day(3).isoformat(), _day(5).isoformat(), 3, 0.5, 30.4, 1.0],
        ]

    def test_a_stored_timeline_goes_back_onto_the_schedule(self):
        games = [GameAhead(_day(2 * i), 0.9 if i < 3 else 0.5, 30.0, 1.0) for i in range(6)]
        timeline = compress(games)
        assert expand(timeline, [g.day for g in games]) == games
        # A game moved into the gap takes the run before it; one before everything takes the first
        moved = expand(timeline, [_day(-1), _day(5), _day(40)])
        assert [g.chance for g in moved] == [0.9, 0.9, 0.5]
        assert expand([], [_day(1)]) == []
