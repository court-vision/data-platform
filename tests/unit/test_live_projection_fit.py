"""Fitting and backtesting the live projection, on seasons built by hand.

The curves are checked on a team small enough to count on paper, and the whole
fit on three synthetic seasons in which one thing is known to be true: every
player rebounds half again as well as he was projected to, and keeps doing it.
"""

import json
import random
from dataclasses import replace
from datetime import date, timedelta

import pytest

from fits import live_projection_fit as fitting
from fits.live_projection_fit import (
    After,
    build_sample,
    fit,
    fit_games,
    fpts,
    history_rows,
    last_season_ranks,
    leave_one_out,
    ages_for,
    records,
    sat_out_season,
    season_priors,
    seat_value,
)
from fits.live_projection_model import BUCKETS, HORIZON, PRE_DEBUT, Coefficients
from fits.live_projection_rows import COEFFICIENTS_PATH
from services.live_projection_shapes import LINE_KEYS, BoxLine, Prior
from services.projection_shapes import Coefficients as SeasonCoefficients

pytestmark = pytest.mark.unit

PER_MINUTE = {"pts": 0.66, "reb": 0.2, "ast": 0.15, "stl": 0.03, "blk": 0.02, "tov": 0.06,
              "fgm": 0.24, "fga": 0.5, "fg3m": 0.06, "fg3a": 0.16, "ftm": 0.12, "fta": 0.15}
OPENER = date(2025, 10, 21)


def _line(pid, team, game, day, minutes, per_minute=PER_MINUTE) -> BoxLine:
    return BoxLine(player_id=pid, team=team, game_id=game, game_date=day, minutes=minutes,
                   stats={k: v * minutes for k, v in per_minute.items()})


def _prior(minutes, games=70.0) -> Prior:
    return Prior(minutes=minutes, games=games, per_game={k: v * minutes for k, v in PER_MINUTE.items()})


def test_a_seat_is_his_games_at_his_line_and_the_rest_at_a_replacements():
    # 50 games at 40 a night, and the 10 he misses at the replacement's 25
    assert seat_value(40.0, 50.0, 60.0, 25.0) == 2250.0
    # Missing games never pays: a player below the replacement fills his own seat either way
    assert seat_value(20.0, 30.0, 60.0, 25.0) == seat_value(20.0, 60.0, 60.0, 25.0) == 1200.0
    # More games projected than the team has left is not a debt
    assert seat_value(40.0, 62.0, 60.0, 25.0) == 2480.0


# ---- the curves, on one small league -------------------------------------------------


EVERY, BACK_THIRD, TRADED, NEVER = 1, 2, 3, 4


def _small_season():
    """AAA plays every other day for 20 games, BBB on the days between. Ten days in:
    one regular has played everything and goes on to; one has just missed two
    and comes back for the third game from here; one is traded to BBB right
    after the morning and plays all of its games; one, projected, never debuts
    this season."""
    lines = []
    for g in range(20):
        day = OPENER + timedelta(days=2 * g)
        lines.append(_line(EVERY, "AAA", f"a{g}", day, 32.0))
        lines.append(_line(90, "AAA", f"a{g}", day, 10.0))
        if g < 3 or g >= 7:
            lines.append(_line(BACK_THIRD, "AAA", f"a{g}", day, 30.0))
        if g < 5:
            lines.append(_line(TRADED, "AAA", f"a{g}", day, 28.0))
        other = day + timedelta(days=1)
        lines.append(_line(91, "BBB", f"b{g}", other, 10.0))
        if g >= 5:
            lines.append(_line(TRADED, "BBB", f"b{g}", other, 28.0))
    priors = {EVERY: _prior(32.0), BACK_THIRD: _prior(30.0), TRADED: _prior(28.0), NEVER: _prior(26.0)}
    return lines, priors


def test_a_sample_is_the_morning_and_what_came_after():
    lines, priors = _small_season()
    sample = build_sample(2025, 10, lines, priors, sat_out={NEVER: "AAA"})

    cutoff = OPENER + timedelta(days=10)
    assert sample.morning.as_of == cutoff and len(sample.morning.ahead["AAA"]) == 15
    assert sample.morning.players[EVERY].n == 5 and sample.after[EVERY] == After(15, 480.0, sample.after[EVERY].totals)
    assert sample.after[EVERY].per_game("min") == 32.0 and sample.after[EVERY].per_game("reb") == pytest.approx(6.4)
    # Out for the last two games before the morning, back for the third after it
    assert sample.morning.players[BACK_THIRD].streak == 2
    assert sample.back_on[BACK_THIRD] == OPENER + timedelta(days=14) and sample.after[BACK_THIRD].games == 13
    # The player who never debuts is placed on his team and has nothing after
    assert sample.morning.players[NEVER].pre and NEVER not in sample.after
    assert len(sample.played_on[TRADED]) == 15


def test_the_curves_count_who_played_each_game_from_the_morning(monkeypatch):
    monkeypatch.setattr(fitting, "CURVE_MIN_PLAYERS", 1)
    monkeypatch.setattr(fitting, "CURVE_SMOOTH", 0)
    lines, priors = _small_season()
    coeffs = fit_games([build_sample(2025, 10, lines, priors, sat_out={NEVER: "AAA"})])

    assert len(coeffs.plays) == BUCKETS and all(len(row) == HORIZON + 1 for row in coeffs.plays)
    # Healthy that morning: one plays every game, and the other's games for his new team fill
    # the slots between his old team's games, so a trade is not an absence. All but the first
    # slot, which closed the day before his first game there.
    assert list(coeffs.plays[0][1:16]) == [0.5] + [1.0] * 14
    # Out two games: misses two more, then plays the rest
    assert list(coeffs.plays[2][1:6]) == [0.0, 0.0, 1.0, 1.0, 1.0]
    # Has not played this season and does not: the curve that keeps a lost year off the board
    assert list(coeffs.plays[PRE_DEBUT][1:16]) == [0.0] * 15
    # Past the games anyone had left, a curve holds its last measured point
    assert coeffs.plays[2][40] == 1.0
    # Once back, both played every game they could
    assert coeffs.played_once_back[0] == 1.0 and coeffs.played_once_back[2] == 1.0


def test_a_point_measured_on_too_few_players_is_carried_from_the_one_before():
    lines, priors = _small_season()
    coeffs = fit_games([build_sample(2025, 10, lines, priors)])
    # Two healthy regulars are not thirty: the healthy curve is the share played once back, flat
    assert set(coeffs.plays[0][1:]) == {coeffs.played_once_back[0]}
    assert set(coeffs.plays[2][1:]) == {0.0}


# ---- the preseason projection of a past season -----------------------------------------


FLAT = SeasonCoefficients(curve={}, gp_beta=[0.72, 0, 0, 0, 0, 0, 0, 0, 0], weights=(7, 2, 1),
                          reg_minutes=0.0, reg_games=0.0, gp_shrink=0.0, espn_weight=0.5)


def test_history_is_rebuilt_from_box_scores_and_projects_the_next_season():
    by_season = {
        year: [_line(pid, "AAA", f"{year}-{g}", date(year, 11, 1) + timedelta(days=2 * g), minutes)
               for g in range(60) for pid, minutes in ((1, 30.0), (2, 20.0))]
        for year in (2023, 2024)
    }
    by_season[2025] = [l for l in by_season[2024] if l.player_id == 1]      # player 2 sits 2025 out ...
    by_season[2026] = by_season[2024]                                        # ... and is back in 2026
    history = history_rows(by_season, {(1, 2024): (27.0, 2018), (2, 2024): (22.0, 2023)})

    row = next(r for r in history[1] if r.season == 2024)
    assert (row.gp, row.minutes, row.age, row.from_year) == (60, 1800.0, 27.0, 2018)
    assert row.totals["reb"] == pytest.approx(0.2 * 1800)

    priors = season_priors(history, 2025, FLAT)
    assert set(priors) == {1, 2}
    assert priors[1].minutes == pytest.approx(30.0, abs=1.0) and priors[1].per_game["reb"] == pytest.approx(6.0, abs=0.3)
    assert set(priors[1].per_game) == set(LINE_KEYS)
    assert ages_for(history, 2025) == {1: 28.0, 2: 23.0}
    # Best first, by last season's fantasy points a game
    assert last_season_ranks(history, 2025) == {1: 0, 2: 1}
    assert fpts(row.totals) / row.gp > fpts(next(r for r in history[2] if r.season == 2024).totals) / 60

    assert sat_out_season(by_season, 2025) == {2: "AAA"}
    # No season after it to come back in: it cannot be told from a career that ended
    assert sat_out_season(by_season, 2026) == {}


# ---- the whole fit, on a league where one thing is true -------------------------------------


MINUTES = (34.0, 32.0, 30.0, 28.0, 26.0, 24.0, 18.0, 14.0, 10.0)


def _synthetic(year: int, rng: random.Random):
    """Two teams, 44 games. Everyone is projected at PER_MINUTE and plays to it,
    with noise, except on the glass: half again as many rebounds, all season."""
    opener = date(year, 10, 21)
    lines, priors = [], {}
    for t, team in enumerate(("AAA", "BBB")):
        for i, minutes in enumerate(MINUTES):
            priors[100 * t + i] = _prior(minutes)
        for g in range(44):
            day = opener + timedelta(days=2 * g + t)
            for i, minutes in enumerate(MINUTES):
                if rng.random() > 0.9:
                    continue
                played = minutes * rng.uniform(0.85, 1.15)
                stats = {k: v * played * rng.uniform(0.6, 1.4) * (1.5 if k == "reb" else 1.0)
                         for k, v in PER_MINUTE.items()}
                lines.append(BoxLine(player_id=100 * t + i, team=team, game_id=f"{team}{g}", game_date=day,
                                     minutes=played, stats=stats))
    return lines, priors


@pytest.fixture(scope="module")
def seasons():
    rng = random.Random(7)
    out = {}
    for year in (2023, 2024, 2025):
        lines, priors = _synthetic(year, rng)
        ranked = {pid: i for i, pid in enumerate(sorted(priors))}
        out[year] = [build_sample(year, days, lines, priors, ranked=ranked) for days in (26, 45)]
    return out


def test_where_this_seasons_games_tell_the_truth_the_fit_believes_them(seasons):
    samples = [s for group in seasons.values() for s in group]
    coeffs = fit(samples)

    weights = coeffs.prior_weights
    # Rebounds: the projection is wrong for everyone, so it gets the smallest weight on the grid
    assert weights["reb"] == fitting.GRID_VOLUME[0]
    # Assists: the projection is the truth and the games are noise around it
    assert weights["ast"] >= 800
    assert set(weights) == set(fitting.VOLUME_KEYS) | set(fitting.SHOOTING)
    assert coeffs.minutes_prior_games in fitting.GRID_MINUTES["minutes_prior_games"]
    assert coeffs.minutes_half_life in fitting.GRID_MINUTES["minutes_half_life"]
    assert len(coeffs.plays) == BUCKETS and 0.85 < coeffs.played_once_back[0] < 0.95
    # Every sample is left with its outlooks attached: what `records` and `score` read
    assert all(s.looks for s in samples) and len(records(samples)) > 60


def test_a_full_fit_keeps_the_near_memory_the_replay_picked():
    fitted = Coefficients.from_json(json.loads(COEFFICIENTS_PATH.read_text()))
    bare = replace(fitted, near_memory=None, near_memory_half_life=0.0, near_memory_regular=None, minutes_half_life=4.0)
    picked = replace(fitted, near_memory=1.5, near_memory_half_life=9.0, near_memory_regular=44.0)
    assert fitting.remembering(bare, picked) == replace(picked, minutes_half_life=4.0)
    # and a committed file without one leaves the fit without one
    assert fitting.remembering(picked, bare) == replace(bare, minutes_half_life=fitted.minutes_half_life)


def test_the_backtest_scores_each_season_with_coefficients_that_never_saw_it(seasons):
    result = leave_one_out(seasons)

    assert set(result) == {"26", "45"}
    for entry in result.values():
        assert entry["players"] > 20 and set(entry["by_season"]) == {"2023", "2024", "2025"}
        assert set(entry["fpts_pg_mae"]) == {"prior", "season", "blend", "live"}
        assert set(entry["per_stat_mae"]["reb"]) == {"blend", "live"}
        for key in ("board_value_blend", "board_value_live", "board_points_live", "board_rho_live",
                    "games_mae_blend", "games_mae_live"):
            assert key in entry
        # The one true thing in this league: the live line finds the rebounds faster than the blend's ten games
        assert entry["per_stat_mae"]["reb"]["live"] < entry["per_stat_mae"]["reb"]["blend"]
        assert entry["fpts_pg_mae"]["live"] < entry["fpts_pg_mae"]["prior"]


def test_each_backtest_worker_starts_with_every_season(monkeypatch):
    """The fitting script's pool initializer. A spawned worker gets a copy of the
    samples; a forked one is handed the very dictionary it already has, which
    must not be emptied on the way in."""
    from scripts import fit_live_projection as script

    samples = {2019: ["a"], 2021: ["b"]}
    monkeypatch.setattr(script, "_BY_SEASON", samples)

    script._share(script._BY_SEASON)        # fork: the same object
    assert script._BY_SEASON == {2019: ["a"], 2021: ["b"]}

    script._share(dict(samples))            # spawn and forkserver: a copy
    assert script._BY_SEASON == {2019: ["a"], 2021: ["b"]}


# ---- the position lift, on one team whose guard sits out ------------------------------------------


def _lift_season(guard_gain: float, center_gain: float, rng: random.Random):
    """Sixty games of one team. The 34-minute guard sits out a game in four; the
    bench guard and the bench center each gain their own minutes when he does."""
    lines, day = [], OPENER
    star, starter, guard, center = 11, 12, 13, 14
    for g in range(60):
        out = rng.random() < 0.25 and 3 <= g
        game = f"g{g}"
        if not out:
            lines.append(_line(star, "AAA", game, day, 34.0))
        lines.append(_line(starter, "AAA", game, day, 30.0))
        lines.append(_line(guard, "AAA", game, day, 12.0 + (guard_gain if out else 0.0) + rng.uniform(-1, 1)))
        lines.append(_line(center, "AAA", game, day, 12.0 + (center_gain if out else 0.0) + rng.uniform(-1, 1)))
        day += timedelta(days=2)
    priors = {star: _prior(34.0), starter: _prior(30.0), guard: _prior(12.0), center: _prior(12.0)}
    return lines, priors, {star: "G", starter: "F", guard: "G", center: "C"}


def _flat_coefficients():
    from fits.live_projection_model import Coefficients

    healthy = (0.0,) + (0.95,) * HORIZON
    return Coefficients(
        plays=(healthy,) * BUCKETS, played_once_back=(0.9,) * BUCKETS, lean_prior_share=0.0, lean_attendance=0.0,
        mean_prior_share=0.7, mean_attendance=0.9, minutes_prior_games=0.0, minutes_half_life=0.0,
        situation_slope=0.13, own_slope_ridge=0.0, usage_slope=0.0, development={},
        prior_weights={k: 400.0 for k in ("reb", "ast", "stl", "blk", "tov", "fga", "fg3a", "fta")}
        | {"fg2": 300.0, "fg3": 300.0, "ft": 150.0},
    )


def _lift_errors(guard_gain, center_gain):
    lines, priors, where = _lift_season(guard_gain, center_gain, random.Random(5))
    coeffs = _flat_coefficients()
    errors = []
    for days in range(20, 110, 6):
        sample = fitting.build_next_games(2025, days, lines, priors)
        errors.append(fitting.next_game_errors(sample, coeffs, where))
    return errors


def test_a_regular_who_sits_the_next_game_out_goes_in_ruled_out_of_it():
    lines, priors, _where = _lift_season(8.0, 0.0, random.Random(5))
    sample = fitting.build_next_games(2025, 30, lines, priors)
    played = sample.played["AAA"]
    # the guard (11) is ruled out exactly when he did not play the team's next game
    assert set(sample.out) == (set() if 11 in played else {11})
    assert all(a.out_next for a in sample.out.values())


def test_the_lift_follows_whether_a_missing_guards_minutes_go_to_the_guard():
    lift, table = fitting.fit_position_lift(_lift_errors(8.0, 0.0))
    assert lift >= 0.75 and table["players_scored"] > 0
    even, _ = fitting.fit_position_lift(_lift_errors(4.0, 4.0))
    assert even < lift


def test_the_lift_is_scored_on_the_next_games_own_minutes():
    # the bench guard's minutes doubled five games before the morning: the near memory has seen most of it
    lines, priors, where = _lift_season(0.0, 0.0, random.Random(5))
    lines = [replace(l, minutes=24.0) if l.player_id == 13 and int(l.game_id[1:]) >= 20 else l for l in lines]
    sample = fitting.build_next_games(2025, 50, lines, priors)      # his team's game 25 is next
    near = replace(_flat_coefficients(), minutes_half_life=6.0, near_memory=1.0, near_memory_half_life=20.0)
    (_, _, season, scored), = fitting.next_game_errors(sample, replace(near, near_memory=None), where, [0.0])
    (_, _, leaning, _), = fitting.next_game_errors(sample, near, where, [0.0])
    assert scored >= 3 and leaning < season - 3.0


def test_coverage_counts_minutes_by_players_with_a_position():
    lines = [_line(1, "AAA", "g0", OPENER, 30.0), _line(2, "AAA", "g0", OPENER, 10.0)]
    assert fitting.position_coverage(lines, {1: "G"}) == 0.75


# ---- the near slope, on the same team ---------------------------------------------------------------


def _near_errors(guard_gain, center_gain):
    lines, priors, where = _lift_season(guard_gain, center_gain, random.Random(5))
    coeffs = replace(_flat_coefficients(), situation_slope=0.05)
    grid = fitting.near_grid(coeffs)
    errors = []
    for days in range(20, 90, 6):
        sample = fitting.build_next_games(2025, days, lines, priors)
        errors.append(fitting.ahead_game_errors(sample, coeffs, where, grid))
    return fitting.fit_near_slope(errors, grid), grid


def test_the_next_games_are_kept_in_order():
    lines, priors, _where = _lift_season(8.0, 0.0, random.Random(5))
    sample = fitting.build_next_games(2025, 30, lines, priors)
    assert len(sample.ahead_played["AAA"]) == fitting.NEAR_GAMES
    assert sample.ahead_played["AAA"][0] == sample.played["AAA"]


def test_the_near_slope_follows_how_much_the_bench_gains_the_night_he_sits():
    (near, half, table), grid = _near_errors(12.0, 12.0)
    assert grid[0] == (0.05, 0.0) and near > 0.05 and half > 0 and table["next_games_scored"] > 0
    # when nobody gains, the season's slope everywhere (or a flatter one) wins
    (calm, _half, _table), _grid = _near_errors(0.0, 0.0)
    assert calm < near


def test_with_no_slope_at_all_a_near_slope_can_still_be_fitted():
    lines, priors, where = _lift_season(12.0, 12.0, random.Random(5))
    coeffs = replace(_flat_coefficients(), situation_slope=0.0)
    grid = fitting.near_grid(coeffs)
    errors = []
    for days in range(20, 90, 6):
        sample = fitting.build_next_games(2025, days, lines, priors)
        errors.append(fitting.ahead_game_errors(sample, coeffs, where, grid))
    near, half, _table = fitting.fit_near_slope(errors, grid)
    # the season's slope is none, and the bench still gains twelve minutes the night he sits
    assert grid[0] == (0.0, 0.0) and near > 0 and half > 0


# ---- the projection's near weight, on players the projection has wrong for a while ------------------


def _drift_season(rng: random.Random, back_after: int = 400):
    """Two teams, sixty games. Each player is projected for `m` minutes and plays `m + gap`,
    a gap that is his own for the season, until game `back_after` of his team, from which he
    plays his projection."""
    lines, priors = [], {}
    gaps = {}
    for t, team in enumerate(("AAA", "BBB")):
        for i, minutes in enumerate(MINUTES):
            pid = 100 * t + i
            priors[pid] = _prior(minutes)
            gaps[pid] = rng.uniform(-6.0, 6.0)
        for g in range(60):
            day = OPENER + timedelta(days=2 * g + t)
            for i, minutes in enumerate(MINUTES):
                pid = 100 * t + i
                gap = gaps[pid] if g < back_after else 0.0
                lines.append(_line(pid, team, f"{team}{g}", day, minutes + gap + rng.uniform(-1.5, 1.5)))
    return lines, priors


def _weight_coefficients():
    return replace(_flat_coefficients(), situation_slope=0.0, minutes_prior_games=3.0, minutes_half_life=6.0)


def _near_prior(lines, priors, mornings=range(20, 70, 6), cutoffs=(26, 45)):
    coeffs = _weight_coefficients()
    grid = fitting.near_prior_grid(coeffs)
    errors = [fitting.ahead_prior_errors(fitting.build_next_games(2025, days, lines, priors), coeffs, {}, grid)
              for days in mornings]
    season_errors = [fitting.season_prior_errors(build_sample(2025, days, lines, priors).attach(coeffs), coeffs, grid)
                     for days in cutoffs]
    return fitting.fit_near_prior(errors, season_errors, grid), grid


def test_the_grid_starts_at_the_seasons_weight_everywhere():
    grid = fitting.near_prior_grid(_weight_coefficients())
    assert grid[0] == (3.0, 0.0) and (0.25, 5.0) in grid and len(grid) == len(set(grid))
    # a near weight that is the season's is not a pair of its own
    same = fitting.near_prior_grid(replace(_weight_coefficients(), minutes_prior_games=2.0))
    assert same[0] == (2.0, 0.0) and all(near != 2.0 for near, _half in same[1:])


def test_the_published_minutes_are_the_projections():
    from fits.live_projection_model import project_player

    lines, priors = _drift_season(random.Random(11))
    coeffs = replace(_weight_coefficients(), near_prior_games=0.25, near_prior_half_life=5.0)
    sample = build_sample(2025, 30, lines, priors).attach(coeffs)
    pool = records([sample])
    assert len(pool) == 18
    for r in pool:
        days = sample.morning.ahead[r.state.team]
        want = project_player(r.state, r.look, days, coeffs, r.generic).minutes
        assert fitting.published_minutes(r.state, r.look, days, coeffs) == want


def test_where_the_projection_stays_wrong_the_near_weight_is_small():
    (near, half, table), grid = _near_prior(*_drift_season(random.Random(11)))
    # every player keeps playing his own minutes: tonight his games say it, with the projection
    # at a fraction of a game, and the rest of the season keeps the pair in the running
    assert near < 1.0 and half > 0
    assert f"{near}/{half}" in table["within_tolerance"] and table["within_tolerance"][0] == "3.0/0.0"
    assert table["minutes_rms_next_game"][f"{near}/{half}"] < table["minutes_rms_next_game"]["3.0/0.0"]
    assert table["next_games_scored"] > 0 and table["season_players_scored"] == 36
    assert set(table["minutes_mae_rest_of_season"]) == {f"{n}/{h}" for n, h in grid}


def test_a_fade_that_costs_the_rest_of_the_season_is_not_in_the_running():
    grid = [(3.0, 0.0), (0.0, 2.0), (0.0, 8.0), (0.5, 2.0), (0.5, 8.0)]
    # per morning: (next ten, next game, player games, next games), then (rest of season, players)
    errors = [[(520.0, 48.0, 100, 10), (500.0, 46.5, 100, 10), (480.0, 46.5, 100, 10),
               (505.0, 46.0, 100, 10), (490.0, 46.0, 100, 10)]]
    whole = [[(290.0, 100), (290.2, 100), (292.0, 100), (290.1, 100), (290.5, 100)]]
    near, half, table = fitting.fit_near_prior(errors, whole, grid)
    # no weight growing back slowly reads the next ten best and costs the season: out. Of the
    # rest, half a game reads the next game best, and its slower fade the next ten
    assert (near, half) == (0.5, 8.0)
    assert table["within_tolerance"] == ["3.0/0.0", "0.0/2.0", "0.5/2.0", "0.5/8.0"]

    # when every fade costs the season, the season's weight stays for every game
    costly = [[(290.0, 100), (292.0, 100), (292.0, 100), (292.0, 100), (292.0, 100)]]
    assert fitting.fit_near_prior(errors, costly, grid)[:2] == (3.0, 0.0)
    # and with nothing scored there is nothing to pick from
    assert fitting.fit_near_prior([], [], grid) == (3.0, 0.0, {})


def test_the_near_weight_counts_players_a_few_games_into_their_season():
    lines, priors = _drift_season(random.Random(11))
    late = 999                                    # joins AAA for its eleventh game, projected for 20
    priors[late] = _prior(20.0)
    lines += [_line(late, "AAA", f"AAA{g}", OPENER + timedelta(days=2 * g), 28.0) for g in range(10, 60)]
    coeffs = _weight_coefficients()
    grid = fitting.near_prior_grid(coeffs)
    with_him = fitting.ahead_prior_errors(fitting.build_next_games(2025, 23, lines, priors), coeffs, {}, grid)
    without = fitting.ahead_prior_errors(
        fitting.build_next_games(2025, 23, [l for l in lines if l.player_id != late], priors), coeffs, {}, grid)
    # two games in on the morning: scored, as the five-game floor of the other steps would not
    assert with_him[0][2] == without[0][2] + fitting.NEAR_GAMES and with_him[0][3] == without[0][3] + 1


def test_the_near_weights_workers_build_their_own_mornings(monkeypatch):
    """The fitting script hands each worker the seasons' inputs once, and a job names its morning."""
    from scripts import fit_live_projection as script

    lines, priors = _drift_season(random.Random(11))
    coeffs = _weight_coefficients()
    grid = fitting.near_prior_grid(coeffs)[:3]
    monkeypatch.setattr(script, "_INPUTS", {})
    script._share_inputs({2025: (lines, priors, {}, {})})

    ahead = script._ahead_prior_errors((2025, 26, coeffs, {}, grid))
    assert ahead == fitting.ahead_prior_errors(fitting.build_next_games(2025, 26, lines, priors, {}, {}), coeffs, {}, grid)
    whole = script._season_prior_errors((2025, 26, coeffs, {}, grid))
    assert whole == fitting.season_prior_errors(build_sample(2025, 26, lines, priors).attach(coeffs), coeffs, grid)
    assert len(whole) == 3 and whole[0][1] == 18


def test_the_rest_of_the_season_is_scored_on_the_line_as_published(monkeypatch):
    """With a lift fitted, the rest-of-season bound reads missing minutes by position, as
    production and the next ten games' half do: a guard out is not a center out."""
    from scripts import fit_live_projection as script
    from fits.live_projection_model import Positions

    lines, priors, where = _lift_season(8.0, 0.0, random.Random(5))
    coeffs = replace(_flat_coefficients(), minutes_prior_games=3.0, minutes_half_life=6.0, position_lift=1.0)
    grid = fitting.near_prior_grid(coeffs)[:3]
    monkeypatch.setattr(script, "_INPUTS", {})
    script._share_inputs({2025: (lines, priors, {}, {})})

    whole = script._season_prior_errors((2025, 40, coeffs, where, grid))
    lifted = build_sample(2025, 40, lines, priors, positions=Positions(where, 1.0)).attach(coeffs)
    assert lifted.morning.positions.lift == 1.0
    assert whole == fitting.season_prior_errors(lifted, coeffs, grid) and whole[0][1] > 0
    # without the positions it is another model's error
    bare = build_sample(2025, 40, lines, priors).attach(coeffs)
    assert whole != fitting.season_prior_errors(bare, coeffs, grid)


def test_a_fade_has_to_read_the_next_ten_games_as_well_as_none():
    grid = [(3.0, 0.0), (0.25, 1.0)]
    whole = [[(290.0, 100), (290.0, 100)]]
    # the near weight reads the next game better and the next ten worse: the season's stays
    worse = [[(1000.0, 300.0, 100, 10), (1100.0, 200.0, 100, 10)]]
    assert fitting.fit_near_prior(worse, whole, grid)[:2] == (3.0, 0.0)
    better = [[(1000.0, 300.0, 100, 10), (990.0, 200.0, 100, 10)]]
    assert fitting.fit_near_prior(better, whole, grid)[:2] == (0.25, 1.0)


# ---- near rates --------------------------------------------------------------------------------------


def _level_season(rng: random.Random, league: float = 1.0, growth: float = 0.0):
    """Two teams, sixty games, everyone at his projected minutes. The whole league rebounds at
    `league` of its projections from the first night on, and AAA's players (the young ones) add
    `growth` to everything but turnovers by the last game, little by little."""
    lines, priors = [], {}
    for t, team in enumerate(("AAA", "BBB")):
        for i, minutes in enumerate(MINUTES):
            priors[100 * t + i] = _prior(minutes)
        for g in range(60):
            day = OPENER + timedelta(days=2 * g + t)
            grown = 1.0 + growth * g / 59 if t == 0 else 1.0
            for i, minutes in enumerate(MINUTES):
                rate = {k: v * (1.0 if k == "tov" else grown) * (league if k == "reb" else 1.0)
                        for k, v in PER_MINUTE.items()}
                lines.append(_line(100 * t + i, team, f"{team}{g}", day, minutes + rng.uniform(-1.0, 1.0), rate))
    return lines, priors, {i: 21.0 for i in range(len(MINUTES))} | {100 + i: 28.0 for i in range(len(MINUTES))}


def _rates_coefficients(**over):
    return replace(_flat_coefficients(), situation_slope=0.0, minutes_prior_games=3.0, **over)


def test_a_league_short_of_its_projections_has_its_level_taken():
    lines, priors, ages = _level_season(random.Random(3), league=0.7)
    coeffs = _rates_coefficients()
    errors = [fitting.next_game_rates_errors(fitting.build_next_games(2025, days, lines, priors, ages), coeffs, {})
              for days in (6, 12, 20)]
    growth, minutes, table = fitting.fit_near_level(errors)
    # rebounds are three tenths down for everyone: the sooner the league's level counts the better
    assert minutes == 0.0 and growth["u22"] <= 0.01
    by_level = list(table["fpts_mae_next_game_by_level_minutes"].values())
    assert by_level == sorted(by_level) and by_level[0] < by_level[-1]
    assert table["next_games_scored"] == 3 * 2 * len(MINUTES)
    assert table["fpts_mae_next_game_by_growth"]["u22"]["next_games"] == 3 * len(MINUTES)


def test_a_young_players_growth_is_fitted_on_his_own_next_game():
    lines, priors, ages = _level_season(random.Random(3), growth=0.0)
    # AAA's players already do 4% more than their projections say, and BBB's what theirs do
    lines = [replace(l, stats={k: v * (1.04 if l.team == "AAA" and k != "tov" else 1.0) for k, v in l.stats.items()})
             for l in lines]
    errors = [fitting.next_game_rates_errors(fitting.build_next_games(2025, 3, lines, priors, ages),
                                             _rates_coefficients(), {})]
    growth, _minutes, _table = fitting.fit_near_level(errors)
    assert growth["u22"] >= 0.03 and "older" not in growth
    assert fitting.fit_near_level([]) == ({}, 0.0, {})


def test_no_half_life_is_the_published_line_without_near_rates():
    lines, priors, ages = _level_season(random.Random(3), league=0.7)
    coeffs = _rates_coefficients(near_development={"u22": 0.0}, near_level_minutes=0.0)
    sample = build_sample(2025, 26, lines, priors, ages).attach(coeffs)
    season, near = fitting.season_rates_errors(sample, coeffs, (0.0, 1000.0))
    # the league stays where it is all season, so its level reads the rest of it better too
    assert near[0] < season[0] and season[1] == near[1] == 2 * len(MINUTES)
    from fits.live_projection_model import project_player
    want = sum(abs(fpts(project_player(r.state, r.look, sample.morning.ahead[r.state.team], coeffs, r.generic).per_game)
                   - fpts(r.after.totals) / r.after.games) for r in records([sample]))
    assert season[0] == want


def test_the_next_ten_games_are_scored_on_the_days_they_are_played():
    lines, priors, ages = _level_season(random.Random(3), league=0.7)
    coeffs = _rates_coefficients(near_level_minutes=0.0)
    sample = fitting.build_next_games(2025, 20, lines, priors, ages)
    grid = (0.0, 2.0, 14.0, 1000.0)
    errors = fitting.ahead_rates_errors(sample, coeffs, {}, grid)
    assert [e[2] for e in errors] == [2 * len(MINUTES) * fitting.NEAR_GAMES] * 4
    assert [e[3] for e in errors] == [2 * len(MINUTES)] * 4
    # the level is real and lasts: the longer it is read the better
    assert errors[0][0] > errors[1][0] > errors[2][0] > errors[3][0]
    # one half-life of a thousand days is the near rates in every game, whole or nearly so
    level = fitting.next_game_rates_errors(sample, coeffs, {})
    assert errors[3][1] == pytest.approx(level["u22"][1][0][0] + level["older"][1][0][0], rel=1e-3)


def test_the_half_life_weighs_the_next_ten_games_against_the_season():
    grid = (0.0, 3.0, 7.0, 21.0, 28.0)
    # per morning: (next ten, next game, player games, next games), then (rest of season, players)
    errors = [[(1000.0, 97.0, 100, 10), (992.0, 96.0, 100, 10), (988.0, 95.9, 100, 10), (987.0, 95.8, 100, 10),
               (980.0, 95.8, 100, 10)]]
    whole = [[(350.0, 100), (350.1, 100), (350.2, 100), (350.6, 100), (351.0, 100)]]
    half, table = fitting.fit_rates_half_life(errors, whole, grid)
    # 28 days reads the next ten best and is past the season's tolerance; 21 costs the season more
    # than it gains over 7
    assert half == 7.0 and table["within_tolerance"] == ["0", "3", "7", "21"]
    # near rates that read the next ten no better than the season's are not taken
    assert fitting.fit_rates_half_life([[(1000.0, 97.0, 100, 10)] * 5], whole, grid)[0] == 0.0
    assert fitting.fit_rates_half_life([], [], grid) == (0.0, {})


def test_the_near_rates_workers_build_their_own_mornings(monkeypatch):
    from fits.live_projection_model import Positions
    from scripts import fit_live_projection as script

    lines, priors, ages = _level_season(random.Random(3), league=0.7)
    coeffs = _rates_coefficients(near_level_minutes=0.0, position_lift=1.0)
    where = {pid: "G" if pid % 2 else "C" for pid in priors}
    monkeypatch.setattr(script, "_INPUTS", {})
    script._share_inputs({2025: (lines, priors, ages, {})})
    sample = fitting.build_next_games(2025, 26, lines, priors, ages, {})
    assert script._next_game_rates_errors((2025, 26, coeffs, where)) == fitting.next_game_rates_errors(sample, coeffs, where)
    assert script._ahead_rates_errors((2025, 26, coeffs, where)) == fitting.ahead_rates_errors(sample, coeffs, where)
    lifted = build_sample(2025, 26, lines, priors, ages, positions=Positions(where, 1.0)).attach(coeffs)
    assert script._season_rates_errors((2025, 26, coeffs, where)) == fitting.season_rates_errors(lifted, coeffs)
