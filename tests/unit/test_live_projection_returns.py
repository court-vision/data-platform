"""
How much less a player plays in his first games back, and how it is fitted
(fits/live_projection_returns.py): the mornings a season is read on, the players each one counts, and
the sizes read off what they went on to play.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta

import pytest

from fits.live_projection_fit import TOLERANCE
from fits.live_projection_model import (
    BUCKETS,
    HORIZON,
    VOLUME_KEYS,
    Coefficients,
    PlayerState,
    return_depth,
    return_ramp,
    role_of,
)
from fits.live_projection_returns import (
    AHEAD,
    AHEAD_DAYS,
    MINUTES,
    RECENT,
    Error,
    Return,
    combine,
    errors,
    fit_first_game,
    fit_returns,
    groups,
    hold_out,
    keeps,
    mornings,
    returns,
    without,
)
from services.live_projection_shapes import LINE_KEYS, BoxLine, Prior

pytestmark = pytest.mark.unit

OPENING = date(2025, 10, 22)
WEMBY, MATE, LATE, GONE = 1, 2, 3, 4


def _day(n: int) -> date:
    return OPENING + timedelta(days=n)


def _coeffs(**over) -> Coefficients:
    base = dict(
        plays=((0.9,) * (HORIZON + 1),) + ((0.5,) * (HORIZON + 1),) * (BUCKETS - 1),
        played_once_back=(0.8,) * BUCKETS,
        lean_prior_share=0.0, lean_attendance=0.0, mean_prior_share=0.7, mean_attendance=0.85,
        minutes_prior_games=0.0, minutes_half_life=0.0, situation_slope=0.0, own_slope_ridge=0.0,
        usage_slope=0.0, development={},
        prior_weights={k: 400.0 for k in VOLUME_KEYS} | {"fg2": 300.0, "fg3": 300.0, "ft": 150.0},
    )
    return Coefficients(**(base | over))


# what the players below really are short of
TRUE = _coeffs(return_minutes=MINUTES, return_one=(0.12, 0.1, 0.02), return_long=(0.2, 0.35, 0.25), return_half_life=5.0,
               return_fade=0.4, debut_short=(0.4, 0.5, 0.3), debut_fade=0.7)


def _prior(minutes: float) -> Prior:
    return Prior(minutes=minutes, games=70.0, per_game={k: 0.0 for k in LINE_KEYS})


def _return(minutes: float, missed=None, *, gap=0, back=0, pre=False, games=1, season=2025, coeffs=TRUE) -> Return:
    """A player who usually plays `minutes` and, in each of his next `games`, what `coeffs` say he does."""
    n = 0 if pre else 10
    state = PlayerState(player_id=WEMBY, team="SAS", minutes=[minutes] * n, vacated=[0.0] * n, vacated_usage=[0.0] * n,
                        current=[True] * n, streak=missed or 0, pre=pre, prior=_prior(minutes), gap=gap, back=back)
    role, chances = role_of(state, coeffs), (0.7,) * games
    short = return_ramp(state, role, chances, missed, 0.8, coeffs)
    return Return(season=season, state=state, role=role, missed=missed, again=0.8, chances=chances,
                  full=(minutes,) * games, played=tuple(minutes * (1.0 - s) for s in short))


def _season(season: int = 2025) -> list[Return]:
    rows = [_return(m, missed, season=season) for m in (8.0, 14.0, 20.0, 25.0, 34.0) for missed in (1, 2, 4, 9, 25)]
    rows += [_return(m, gap=gap, back=back, season=season) for m in (14.0, 34.0) for gap in (2, 12) for back in (1, 2, 3)]
    rows += [_return(m, missed, pre=True, season=season) for m in (10.0, 20.0, 34.0) for missed in (1, 12)]
    return rows + [_return(m, 6, pre=True, games=AHEAD, season=season) for m in (10.0, 20.0, 34.0)]


# ---- the mornings and the players on them ------------------------------------------------------------


def _line(pid: int, game: int, minutes: float, team: str = "SAS") -> BoxLine:
    return BoxLine(player_id=pid, team=team, game_id=f"{team}{game}", game_date=_day(2 * game), minutes=minutes,
                   stats={k: 0.0 for k in LINE_KEYS})


def _lines() -> list[BoxLine]:
    """SAS every other day: Wemby misses games 3 to 6 and is back in the seventh, LATE plays his first in it."""
    lines = [_line(MATE, g, 30.0) for g in range(12)]
    lines += [_line(WEMBY, g, 24.0 if g == 7 else 34.0) for g in (0, 1, 2, 7, 8, 9, 10, 11)]
    return lines + [_line(LATE, g, 12.0) for g in (7, 8, 9, 10, 11)]


PRIORS = {WEMBY: _prior(34.0), MATE: _prior(30.0), LATE: _prior(24.0), GONE: _prior(20.0)}


def test_a_season_is_read_on_its_game_days_and_ten_games_ahead_once_a_week():
    read = dict(mornings(_lines()))
    assert _day(2) not in read and read[_day(4)] == 1 and read[_day(6)] == 1
    assert read[_day(14)] == AHEAD == 10 and AHEAD_DAYS[0] == 14
    assert _day(21) in read and max(read) <= _day(22)


def _read(*days: int, games: int = 1) -> dict[tuple[int, int], Return]:
    out = {}
    for n in days:
        for r in returns(2025, [(_day(n), games)], _lines(), PRIORS, {}, {GONE: "SAS"}, _coeffs(), {}):
            out[(n, r.state.player_id)] = r
    return out


def test_a_morning_counts_who_comes_back_and_who_just_has():
    read = _read(12, 14, 16, 18)
    # on the morning he is still out he plays no game, and on that of his return he has missed four
    assert (12, WEMBY) not in read
    back = read[(14, WEMBY)]
    assert (back.missed, back.state.pre, back.played, back.full) == (4, False, (24.0,), (34.0,))
    after = read[(16, WEMBY)]
    assert (after.missed, after.state.gap, after.state.back, after.played) == (None, 4, 1, (34.0,))
    assert read[(18, WEMBY)].state.back == 2
    # a first game of the season is his projection's minutes, and from then on he is nobody's return
    debut = read[(14, LATE)]
    assert (debut.missed, debut.state.pre, debut.full, debut.played, debut.usual) == (7, True, (24.0,), (12.0,), 24.0)
    assert (16, LATE) not in read
    # who never missed one, or never played at all, says nothing
    assert not any(pid in (MATE, GONE) for _n, pid in read)


def test_the_games_ahead_are_the_ones_he_played():
    ahead = _read(10, games=4)[(10, WEMBY)]
    # out of the next two, back in the third
    assert ahead.missed == 2 and ahead.played == (None, None, 24.0, 34.0) and ahead.chances[0] == 0.0


def test_a_player_long_back_is_not_counted():
    lines = [_line(MATE, g, 30.0) for g in range(12)] + [_line(WEMBY, g, 34.0) for g in range(12) if g != 1]
    rows = returns(2025, [(_day(2 * g), 1) for g in range(2, 12)], lines, PRIORS, {}, {}, _coeffs(), {})
    assert [r.state.back for r in rows if r.missed is None] == list(range(1, RECENT + 1))


# ---- the fit -----------------------------------------------------------------------------------------


def test_the_sizes_the_games_were_played_at_are_found():
    fitted, tried = fit_returns(_season(), without(TRUE))
    assert fitted.return_one == pytest.approx(TRUE.return_one, abs=0.002)
    assert fitted.return_long == pytest.approx(TRUE.return_long, abs=0.002)
    assert (fitted.return_minutes, fitted.return_half_life) == (MINUTES, 5.0)
    assert fitted.debut_short == pytest.approx(TRUE.debut_short, abs=0.001)
    assert (fitted.return_fade, fitted.debut_fade) == (0.4, 0.7)
    assert min(tried["rms_first_game_back_by_half_life"], key=tried["rms_first_game_back_by_half_life"].get) == "5"
    assert return_depth(34.0, 9, False, fitted) == pytest.approx(return_depth(34.0, 9, False, TRUE), abs=0.002)


def test_a_player_who_gains_minutes_by_being_away_is_short_of_none():
    rows = [replace(r, played=tuple(m * 1.2 for m in r.full)) for r in _season()]
    fitted, _halves = fit_first_game(rows, without(TRUE))
    assert set(fitted.return_one) | set(fitted.return_long) | set(fitted.debut_short) == {0.0}


def test_with_no_one_coming_back_nothing_is_fitted():
    rows = [r for r in _season() if r.missed is None]
    assert fit_returns(rows, TRUE) == (without(TRUE), {})


def test_every_game_belongs_to_one_part_of_the_ramp():
    by = groups(_season())
    assert {name: len(rows) for name, rows in by.items()} == {
        "first_game_back": 25, "first_of_the_season": 9, "just_back": 12,
        "next_ten_out": 0, "next_ten_before_the_first": 3, "next_ten_just_back": 0,
    }


def test_a_season_is_scored_by_a_fit_that_never_saw_it():
    by_season = {2024: _season(2024), 2025: _season(2025)}
    # 2025's players lost nothing by being away: the fit on 2024 takes minutes off them all the same
    by_season[2025] = [replace(r, played=r.full) for r in by_season[2025]]
    fold = hold_out(by_season, 2025, without(TRUE))
    assert fold["first_game_back"]["none"].squared == 0.0 < fold["first_game_back"]["ramp"].squared
    both = combine([fold, hold_out(by_season, 2024, without(TRUE))])
    assert both["first_game_back"]["none"]["games"] == 50 and both["first_game_back"]["none"]["too_high"] > 0


def test_an_error_adds_up():
    error = Error()
    error.add(30.0, 27.0)
    error.add(20.0, 24.0)
    assert (error + error).record() == {"games": 4, "rms": 3.5355, "mae": 3.5, "too_high": -0.5}
    assert errors([_return(34.0, 1)], TRUE).squared == pytest.approx(0.0)


def test_the_ramp_stays_only_when_the_rest_of_the_season_was_scored_and_no_worse():
    assert keeps(100.0, 99.0, 40) and keeps(100.0, 100.0 * (1.0 + TOLERANCE), 40)
    assert not keeps(100.0, 100.5, 40)
    assert not keeps(0.0, 0.0, 0)
