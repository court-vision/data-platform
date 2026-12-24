"""
Fit the live projection's coefficients and write them, with their backtest, to
static/live_projection_coefficients.json.

    python scripts/fit_live_projection.py                  # from nba.player_game_stats and nba.player_history
    python scripts/fit_live_projection.py --from-csv DIR   # from CSVs (pgs_<season>.csv + player_history.csv)
    python scripts/fit_live_projection.py --position-lift-only [--from-csv DIR]
                                                           # refit the position lift alone, the rest as committed
    python scripts/fit_live_projection.py --near-slope-only [--from-csv DIR]
                                                           # refit the near slope alone, the rest as committed
    python scripts/fit_live_projection.py --near-prior-only [--from-csv DIR]
                                                           # refit the projection's near weight alone, the same
    python scripts/fit_live_projection.py --near-rates-only [--from-csv DIR]
                                                           # refit the near rates alone, the same
    python scripts/fit_live_projection.py --chances-only --reports DIR [--from-csv DIR]
                                                           # refit the bench's chances, the reports' word and the second nights alone
    python scripts/fit_live_projection.py --returns-only [--from-csv DIR]
                                                           # refit the minutes of a player's first games back alone

Run once each offseason, after the season just finished is whole in
nba.player_game_stats. The file is committed: the projection is reproducible
from the repo, and a refit shows up as a reviewable diff.

What is fitted and scored is the Python copy of the model (`fits/`), which no
part of the service runs: the stored projection is the pricing engine's
(features, `engine/`), built on its own bundled copy of this file
(`engine/coefficients/`). So a refit is adopted there, and it measures the
model in use only while the copy and the engine are the same model, which the
engine's parity corpus checks (`scripts/dump_engine_corpus.py`).

Two things are made. The production fit uses every past season. The backtest
refits on all of them but one and scores that one, for each season in turn, so
the numbers in the file measure the method on seasons it never saw
(fits/live_projection_fit.py says what is fitted and how it is scored).

A season is used when the two before it are there (its preseason projection is
built from them), it is finished, and it is not 2020-21, whose December start
puts every date in the wrong place.

The position lift is fitted last, with everything else held, on the seasons
where players with a known position (nba.players.position) played nearly
every minute (fits/live_projection_fit.py, step 5). `--position-lift-only`
fits it alone against the committed file and writes the file back with only
that number, its record and the version changed.

The near slope (the situation slope for each team's next game, fading to the
season's) is fitted after the lift, on the same mornings, with the lift in
(step 6). `--near-slope-only` does the same for it.

The projection's near weight on minutes (its weight for each team's next
game, growing back to the season's) is fitted next, with the lift and the near
slope in, on every usable season's mornings and bounded by the rest-of-season
minutes of the published line on the fit's own days (step 7).
`--near-prior-only` does the same for it.

The near rates (what a player does per minute now: his growth so far, and the
projection's part at the league's level this season, closing to the season's
rates over the days ahead) are fitted last, with all of the above in, the same
way: on every usable season's mornings, bounded by the rest-of-season fantasy
points a game of the published line (step 8). `--near-rates-only` does the
same for them.

The chances of a player down the bench, of a next game the injury reports speak
of without naming him, and of the second night of a back-to-back are fitted on
the seasons whose NBA injury reports are in the `--reports` directory (step 9,
fits/live_projection_chances.py). Its `reports_<season>.csv` files are kept
outside this repository. A full fit without them keeps the committed ones.
`--chances-only` fits them alone.

What a player is short of in his first games back from an absence is fitted
last, on every usable season's game days (step 10,
fits/live_projection_returns.py), and kept only while the rest-of-season
fantasy points a game of the published line stay as good. `--returns-only`
fits it alone.

How much more a player's newest games count for the games just ahead (the near
memory) is not fitted here: it was picked on the engine's replay, which prices
every night of eight seasons (features, engine/experiments/). A full fit carries
it over from the committed file, and fits everything from the lift on beside it.

The CSV directory holds one `pgs_<season>.csv` per season (player_id, team_id,
game_id, game_date, min, the box score columns, oreb, dreb: regular season
only), `player_history.csv` (player_id, season, age, from_year) and
`players.csv` (player_id, name, position).
"""

from __future__ import annotations

import argparse
import csv
import glob
import json
import os
import sys
from dataclasses import replace
from datetime import date, datetime, timezone
from multiprocessing import Pool
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from fits import live_projection_chances as chances  # noqa: E402
from fits import live_projection_fit as fitting  # noqa: E402
from fits import live_projection_returns as coming_back  # noqa: E402
from fits.live_projection_model import Coefficients, Positions  # noqa: E402
from services.live_projection_shapes import LINE_KEYS, BoxLine  # noqa: E402
from services.projection_shapes import Coefficients as SeasonCoefficients  # noqa: E402
from services.projection_shapes import season_label, season_start  # noqa: E402

OUT = ROOT / "static" / "live_projection_coefficients.json"
SEASON_COEFFICIENTS = ROOT / "static" / "cv_projection_coefficients.json"
SKIPPED_SEASONS = (2020,)
STAT_COLUMNS = LINE_KEYS + ("oreb", "dreb")

_BY_SEASON: dict = {}        # the samples, shared with the backtest's worker processes
_INPUTS: dict = {}           # season -> (lines, priors, ages, sat out), shared with the near weight's


def lines_from_csv(directory: str) -> tuple[dict[int, list[BoxLine]], dict]:
    lines: dict[int, list[BoxLine]] = {}
    for path in sorted(glob.glob(os.path.join(directory, "pgs_*.csv"))):
        season = int(os.path.basename(path)[4:8])
        with open(path) as f:
            lines[season] = [
                BoxLine(
                    player_id=int(r["player_id"]), team=r["team_id"], game_id=r["game_id"],
                    game_date=date.fromisoformat(r["game_date"][:10]), minutes=float(r["min"] or 0),
                    stats={k: float(r.get(k) or 0) for k in STAT_COLUMNS},
                )
                for r in csv.DictReader(f) if r.get("team_id") and r.get("game_id")
            ]
    bio: dict = {}
    with open(os.path.join(directory, "player_history.csv")) as f:
        for r in csv.DictReader(f):
            bio[(int(r["player_id"]), season_start(r["season"]))] = (
                float(r["age"]) if r.get("age") else None,
                int(float(r["from_year"])) if r.get("from_year") else None,
            )
    return lines, bio


def lines_from_db() -> tuple[dict[int, list[BoxLine]], dict]:
    import db.base  # noqa: F401 (plugs this service's database into the tables)
    from cv_core.db.models.nba import PlayerHistory
    from cv_core.db.models.nba.player_game_stats import PlayerGameStats as G

    columns = [getattr(G, k) for k in STAT_COLUMNS]
    query = (
        G.select(G.player, G.team, G.game, G.game_date, G.season, G.min, *columns)
        .where((G.season_type == "regular") & G.game.is_null(False) & G.team.is_null(False))
        .tuples()
    )
    lines: dict[int, list[BoxLine]] = {}
    for pid, team, game_id, day, season, minutes, *stats in query.iterator():
        lines.setdefault(season_start(season), []).append(BoxLine(
            player_id=pid, team=team, game_id=game_id, game_date=day, minutes=float(minutes or 0),
            stats={k: float(v or 0) for k, v in zip(STAT_COLUMNS, stats)},
        ))
    bio = {
        (r.player_id, season_start(r.season)): (float(r.age) if r.age is not None else None, r.from_year)
        for r in PlayerHistory.select(PlayerHistory.player_id, PlayerHistory.season, PlayerHistory.age,
                                      PlayerHistory.from_year)
    }
    return lines, bio


def positions_from_csv(directory: str) -> dict[int, str]:
    path = os.path.join(directory, "players.csv")
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        return {int(r["player_id"]): r["position"].strip() for r in csv.DictReader(f) if (r.get("position") or "").strip()}


def positions_from_db() -> dict[int, str]:
    from services.live_projection_inputs import player_positions
    return player_positions()


def names_from_csv(directory: str) -> dict[int, str]:
    with open(os.path.join(directory, "players.csv")) as f:
        return {int(r["player_id"]): r["name"] for r in csv.DictReader(f) if r.get("name")}


def names_from_db() -> dict[int, str]:
    import db.base  # noqa: F401 (plugs this service's database into the tables)
    from cv_core.db.models.nba import Player
    return dict(Player.select(Player.id, Player.name).tuples())


def usable(lines: dict[int, list[BoxLine]]) -> list[int]:
    out = []
    for season, rows in sorted(lines.items()):
        if season in SKIPPED_SEASONS or season - 1 not in lines or season - 2 not in lines:
            continue
        if max(l.game_date for l in rows) < date(season + 1, 3, 1):
            continue                    # still being played
        out.append(season)
    return out


def _share(samples: dict) -> None:
    """A worker's start: the samples, handed over whole. A forked worker would
    inherit them, but a spawned one (macOS and Windows; forkserver, Python
    3.14's default on Linux) starts with an empty `_BY_SEASON`. Rebound, not
    filled in place: under fork `samples` is that same dictionary."""
    global _BY_SEASON
    _BY_SEASON = samples


def _fold(season: int) -> dict:
    return fitting.hold_out(_BY_SEASON, season)


def _next_game_errors(job: tuple) -> list:
    sample, coeffs, positions = job
    return fitting.next_game_errors(sample, coeffs, positions)


def _ahead_game_errors(job: tuple) -> list:
    sample, coeffs, positions, grid = job
    return fitting.ahead_game_errors(sample, coeffs, positions, grid)


def _share_inputs(inputs: dict) -> None:
    """A worker's start for the near weight: each season's inputs, as `_share` hands over the samples."""
    global _INPUTS
    _INPUTS = inputs


def _ahead_prior_errors(job: tuple) -> list:
    season, days, coeffs, positions, grid = job
    sample = fitting.build_next_games(season, days, *_INPUTS[season])
    return fitting.ahead_prior_errors(sample, coeffs, positions, grid)


def _season_prior_errors(job: tuple) -> list:
    season, days, coeffs, positions, grid = job
    lines, priors, ages, sat_out = _INPUTS[season]
    # the line as it is published: missing minutes weighed by position, at the fitted lift
    sample = fitting.build_sample(season, days, lines, priors, ages, sat_out=sat_out,
                                  positions=Positions(positions, coeffs.position_lift)).attach(coeffs)
    return fitting.season_prior_errors(sample, coeffs, grid)


def _next_game_rates_errors(job: tuple) -> dict:
    season, days, coeffs, positions = job
    sample = fitting.build_next_games(season, days, *_INPUTS[season])
    return fitting.next_game_rates_errors(sample, coeffs, positions)


def _ahead_rates_errors(job: tuple) -> list:
    season, days, coeffs, positions = job
    sample = fitting.build_next_games(season, days, *_INPUTS[season])
    return fitting.ahead_rates_errors(sample, coeffs, positions)


def _season_rates_errors(job: tuple) -> list:
    season, days, coeffs, positions = job
    lines, priors, ages, sat_out = _INPUTS[season]
    sample = fitting.build_sample(season, days, lines, priors, ages, sat_out=sat_out,
                                  positions=Positions(positions, coeffs.position_lift)).attach(coeffs)
    return fitting.season_rates_errors(sample, coeffs)


def _next_games(job: tuple) -> list:
    season, days, coeffs = job
    lines, priors, reports, ages = _INPUTS[season]
    return chances.next_games(season, days, lines, priors, reports, coeffs, ages)


def _chance_fold(season: int) -> dict:
    by_season, coeffs = _INPUTS["rows"], _INPUTS["coeffs"]
    return chances.hold_out(by_season, season, coeffs)


def _returns(job: tuple) -> list:
    season, read, coeffs, positions = job
    return coming_back.returns(season, read, *_INPUTS[season], coeffs, positions)


def _returns_fold(season: int) -> dict:
    return coming_back.hold_out(_INPUTS["rows"], season, _INPUTS["coeffs"])


def _season_returns_errors(job: tuple) -> list:
    """The published line's error over the rest of the season at each of `variants`, as
    `_season_rates_errors` has it for each half-life."""
    season, days, variants, positions = job
    lines, priors, ages, sat_out = _INPUTS[season]
    out = []
    for coeffs in variants:
        sample = fitting.build_sample(season, days, lines, priors, ages, sat_out=sat_out,
                                      positions=Positions(positions, coeffs.position_lift)).attach(coeffs)
        out += fitting.season_rates_errors(sample, coeffs, (coeffs.near_rates_half_life,))
    return out


def versioned(version: str, part: str) -> str:
    """`version` with its `+<part>-<date>` segment set to today's, the others kept. A second fit of
    the same day ends in `.2`: a file that replaces another never has its version."""
    base, *parts = version.split("+")
    kept = [p for p in parts if not p.startswith(f"{part}-")]
    today = f"{part}-{date.today().isoformat()}"
    before = [int(p[len(today) + 1:] or 1) for p in parts if p == today or p.startswith(f"{today}.")]
    return "+".join([base, *kept, f"{today}.{max(before) + 1}" if before else today])


def covered_mornings(lines: dict[int, list[BoxLine]], seasons: list[int], positions: dict[int, str],
                     history: dict, season_coeffs: SeasonCoefficients) -> tuple[list[int], list]:
    """The seasons nearly every minute of which was played by a player with a known position, and
    their mornings (`fitting.POSITION_DAYS`) with each team's next games."""
    covered = [s for s in seasons if fitting.position_coverage(lines[s], positions) >= fitting.POSITION_COVERAGE]
    samples = []
    for season in covered:
        priors = fitting.season_priors(history, season, season_coeffs)
        ages = fitting.ages_for(history, season)
        sat_out = fitting.sat_out_season(lines, season)
        samples += [fitting.build_next_games(season, days, lines[season], priors, ages, sat_out)
                    for days in fitting.POSITION_DAYS]
    return covered, samples


def position_lift(lines: dict[int, list[BoxLine]], seasons: list[int], bio: dict, positions: dict[int, str],
                  coeffs: Coefficients, history: dict, season_coeffs: SeasonCoefficients, jobs: int) -> tuple[float, dict]:
    """The position lift (fits.live_projection_fit, step 5) over `coeffs`, and its record."""
    covered, samples = covered_mornings(lines, seasons, positions, history, season_coeffs)
    if not covered:
        print("no season has enough positions to fit the lift on (a full fit writes 0)", file=sys.stderr)
        return 0.0, {"seasons": [], "note": "no season with enough positions"}
    work = [(sample, coeffs, positions) for sample in samples]
    with Pool(max(1, jobs)) as pool:
        errors = pool.map(_next_game_errors, work)
    lift, table = fitting.fit_position_lift(errors)
    return lift, {
        "seasons": [season_label(s) for s in covered], "mornings": len(work),
        "days_after_opening_night": [fitting.POSITION_DAYS[0], fitting.POSITION_DAYS[-1], 7],
        "coverage": {season_label(s): round(fitting.position_coverage(lines[s], positions), 3) for s in seasons},
        **table,
    }


def near_slope(lines: dict[int, list[BoxLine]], seasons: list[int], positions: dict[int, str], coeffs: Coefficients,
               history: dict, season_coeffs: SeasonCoefficients, jobs: int) -> tuple[Optional[float], float, dict]:
    """The near slope and its half-life (fits.live_projection_fit, step 6) over `coeffs`, lift
    included, and their record. None when no season has enough positions for the mornings."""
    covered, samples = covered_mornings(lines, seasons, positions, history, season_coeffs)
    if not covered:
        print("no season has enough positions for the near slope's mornings", file=sys.stderr)
        return None, 0.0, {"seasons": [], "note": "no season with enough positions"}
    grid = fitting.near_grid(coeffs)
    with Pool(max(1, jobs)) as pool:
        errors = pool.map(_ahead_game_errors, [(sample, coeffs, positions, grid) for sample in samples])
    near, half, table = fitting.fit_near_slope(errors, grid)
    if not half:
        near = None                     # the season's slope everywhere won
    return near, half, {
        "seasons": [season_label(s) for s in covered], "mornings": len(samples),
        "games_ahead": fitting.NEAR_GAMES, "season_slope": coeffs.situation_slope,
        "position_lift": coeffs.position_lift, **table,
    }


def season_inputs(lines: dict[int, list[BoxLine]], seasons: list[int], history: dict,
                  season_coeffs: SeasonCoefficients) -> dict:
    """Each season's box scores, projections, ages and who sat it out (`_INPUTS`). The mornings of
    steps 7 and 8 are built from them in the workers: a season's box scores go to each once, not
    with every morning."""
    return {
        season: (lines[season], fitting.season_priors(history, season, season_coeffs),
                 fitting.ages_for(history, season), fitting.sat_out_season(lines, season))
        for season in seasons
    }


def near_prior(lines: dict[int, list[BoxLine]], seasons: list[int], positions: dict[int, str], coeffs: Coefficients,
               history: dict, season_coeffs: SeasonCoefficients, jobs: int) -> tuple[Optional[float], float, dict]:
    """The projection's near weight on minutes and its half-life (fits.live_projection_fit,
    step 7) over `coeffs`, lift and near slope included, and their record."""
    inputs = season_inputs(lines, seasons, history, season_coeffs)
    grid = fitting.near_prior_grid(coeffs)
    ahead = [(season, days, coeffs, positions, grid) for season in seasons for days in fitting.LEVEL_DAYS]
    whole = [(season, days, coeffs, positions, grid) for season in seasons for days in fitting.CUTOFFS]
    with Pool(max(1, jobs), initializer=_share_inputs, initargs=(inputs,)) as pool:
        errors = pool.map(_ahead_prior_errors, ahead, chunksize=1)
        season_errors = pool.map(_season_prior_errors, whole, chunksize=1)
    near, half, table = fitting.fit_near_prior(errors, season_errors, grid)
    if not half:
        near = None                     # the season's weight everywhere won
    return near, half, {
        "seasons": [season_label(s) for s in seasons], "mornings": len(ahead),
        "days_after_opening_night": list(fitting.LEVEL_DAYS),
        "games_ahead": fitting.NEAR_GAMES, "season_prior_games": coeffs.minutes_prior_games,
        "rest_of_season_mornings": len(whole), "rest_of_season_days_after_opening_night": list(fitting.CUTOFFS),
        **table,
    }


def near_rates(lines: dict[int, list[BoxLine]], seasons: list[int], positions: dict[int, str], coeffs: Coefficients,
               history: dict, season_coeffs: SeasonCoefficients, jobs: int) -> tuple[Coefficients, dict]:
    """`coeffs` with the near rates (fits.live_projection_fit, step 8) fitted over everything else
    in them, and their record. Without near rates when the season's everywhere won, or when there
    was nothing to score."""
    coeffs = replace(coeffs, near_development={}, near_level_minutes=0.0, near_rates_half_life=0.0)
    inputs = season_inputs(lines, seasons, history, season_coeffs)
    with Pool(max(1, jobs), initializer=_share_inputs, initargs=(inputs,)) as pool:
        first = [(season, days, coeffs, positions) for season in seasons for days in fitting.LEVEL_DAYS]
        growth, minutes, level_table = fitting.fit_near_level(pool.map(_next_game_rates_errors, first, chunksize=1))
        if not level_table:
            return coeffs, {}
        near = replace(coeffs, near_development=growth, near_level_minutes=minutes)
        ahead = [(season, days, near, positions) for season in seasons for days in fitting.POSITION_DAYS]
        whole = [(season, days, near, positions) for season in seasons for days in fitting.CUTOFFS]
        half, table = fitting.fit_rates_half_life(pool.map(_ahead_rates_errors, ahead, chunksize=1),
                                                  pool.map(_season_rates_errors, whole, chunksize=1))
    record = {
        "seasons": [season_label(s) for s in seasons], "next_game_mornings": len(first),
        "next_game_days_after_opening_night": list(fitting.LEVEL_DAYS),
        "season_development": dict(coeffs.development), **level_table,
        "mornings": len(ahead), "games_ahead": fitting.NEAR_GAMES,
        "rest_of_season_mornings": len(whole), "rest_of_season_days_after_opening_night": list(fitting.CUTOFFS),
        **table,
    }
    return (replace(near, near_rates_half_life=half) if half else coeffs), record


def play_chances(lines: dict[int, list[BoxLine]], seasons: list[int], names: dict[int, str], directory: str,
                 coeffs: Coefficients, history: dict, season_coeffs: SeasonCoefficients,
                 jobs: int) -> tuple[Coefficients, dict]:
    """`coeffs` with the bench's chances, the reports' word and the second nights of back-to-backs
    (fits.live_projection_chances, step 9) fitted on the `seasons` with reports in `directory`, and
    their record. `coeffs` as they are and no record when the reports are too few: under two seasons, or a word the model needs without the players
    to measure it (such a file would not load)."""
    paths = {season: Path(directory) / f"reports_{season}.csv" for season in seasons}
    covered = [season for season in seasons if paths[season].exists()]
    if len(covered) < 2:
        return coeffs, {}
    inputs = {season: (lines[season], fitting.season_priors(history, season, season_coeffs),
                       chances.Reports.read(paths[season], names, (l.player_id for l in lines[season])),
                       fitting.ages_for(history, season))
              for season in covered}
    days = {season: chances.game_days(lines[season]) for season in covered}
    parts = [(season, days[season][i::jobs], coeffs) for season in covered for i in range(max(1, jobs))]
    by_season: dict[int, list] = {season: [] for season in covered}
    with Pool(max(1, jobs), initializer=_share_inputs, initargs=(inputs,)) as pool:
        for (season, *_rest), rows in zip(parts, pool.map(_next_games, parts, chunksize=1)):
            by_season[season] += rows
    with Pool(max(1, jobs), initializer=_share_inputs, initargs=({"rows": by_season, "coeffs": coeffs},)) as pool:
        folds = pool.map(_chance_fold, covered, chunksize=1)
    fitted, tried = chances.fit_chances([r for season in covered for r in by_season[season]], coeffs)
    try:
        Coefficients.from_json(fitted.to_json())
    except ValueError as exc:
        print(f"the reports do not cover the chances: {exc}", file=sys.stderr)
        return coeffs, {}
    return fitted, {
        "seasons": [season_label(s) for s in covered], "mornings": sum(len(d) for d in days.values()),
        "players": sum(len(rows) for rows in by_season.values()),
        "held_out": chances.combine(folds), **tried,
    }


def chances_or_committed(doc: dict, lines: dict[int, list[BoxLine]], seasons: list[int], names: dict[int, str],
                         directory: Optional[str], coeffs: Coefficients, history: dict,
                         season_coeffs: SeasonCoefficients, jobs: int) -> tuple[Coefficients, Optional[dict]]:
    """`play_chances` for a full fit. With no reports to fit them on, or too few of them, the
    chances of `doc` (the committed file) and their record are carried over, never dropped."""
    if directory:
        fitted, record = play_chances(lines, seasons, names, directory, coeffs, history, season_coeffs, jobs)
        if record:
            return fitted, record
    print("no reports, or too few, to fit on: the chances fitted on them stay as committed", file=sys.stderr)
    return chances.carried_over(coeffs, Coefficients.from_json(doc)), doc.get("chance_fit")


def first_games_back(lines: dict[int, list[BoxLine]], seasons: list[int], positions: dict[int, str], coeffs: Coefficients,
                     history: dict, season_coeffs: SeasonCoefficients, jobs: int) -> tuple[Coefficients, dict]:
    """`coeffs` with what a player is short of in his first games back (fits.live_projection_returns,
    step 10) fitted over everything else in them, and their record. With nothing taken off when that
    costs the rest of the season more than the fit's tolerance, or when no one came back."""
    bare = coming_back.without(coeffs)
    inputs = season_inputs(lines, seasons, history, season_coeffs)
    read = {season: coming_back.mornings(lines[season]) for season in seasons}
    parts = [(season, read[season][i::jobs], bare, positions) for season in seasons for i in range(max(1, jobs))]
    by_season: dict[int, list] = {season: [] for season in seasons}
    with Pool(max(1, jobs), initializer=_share_inputs, initargs=(inputs,)) as pool:
        for (season, *_rest), rows in zip(parts, pool.map(_returns, parts, chunksize=1)):
            by_season[season] += rows
        fitted, tried = coming_back.fit_returns([r for season in seasons for r in by_season[season]], bare)
        if not tried:
            return bare, {}
        whole = [(season, days, (bare, fitted), positions) for season in seasons for days in fitting.CUTOFFS]
        season_errors = pool.map(_season_returns_errors, whole, chunksize=1)
    with Pool(max(1, jobs), initializer=_share_inputs, initargs=({"rows": by_season, "coeffs": bare},)) as pool:
        folds = pool.map(_returns_fold, seasons, chunksize=1)
    none, ramp = (sum(e[i][0] for e in season_errors) for i in (0, 1))
    scored = sum(e[0][1] for e in season_errors)
    kept = coming_back.keeps(none, ramp, scored)
    return (fitted if kept else bare), {
        "seasons": [season_label(s) for s in seasons], "mornings": sum(len(r) for r in read.values()),
        "minutes_held_out": coming_back.combine(folds),
        "first_game_back_rms_by_season": {
            season_label(season): {which: e.record()["rms"] for which, e in fold["first_game_back"].items()}
            for season, fold in zip(seasons, folds)
        },
        **tried,
        "season_players_scored": scored, "rest_of_season_tolerance": fitting.TOLERANCE,
        "fpts_mae_rest_of_season": {name: round(e / max(scored, 1), 4) for name, e in (("none", none), ("ramp", ramp))},
        "kept": kept,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--from-csv", help="directory of box score CSVs")
    parser.add_argument("--out", default=str(OUT))
    parser.add_argument("--jobs", type=int, default=4, help="processes for the backtest's folds")
    parser.add_argument("--no-backtest", action="store_true", help="fit only (the file then carries no backtest)")
    parser.add_argument("--position-lift-only", action="store_true",
                        help="refit the position lift alone over the committed coefficients")
    parser.add_argument("--near-slope-only", action="store_true",
                        help="refit the near slope alone over the committed coefficients")
    parser.add_argument("--near-prior-only", action="store_true",
                        help="refit the projection's near weight on minutes alone over the committed coefficients")
    parser.add_argument("--near-rates-only", action="store_true",
                        help="refit the near rates alone over the committed coefficients")
    parser.add_argument("--chances-only", action="store_true",
                        help="refit the bench's chances and the reports' word alone over the committed coefficients")
    parser.add_argument("--returns-only", action="store_true",
                        help="refit the minutes of a player's first games back alone over the committed coefficients")
    parser.add_argument("--reports", help="directory of past seasons' injury reports, reports_<season>.csv")
    args = parser.parse_args()
    args.jobs = max(1, args.jobs)
    if args.chances_only and not args.reports:
        parser.error("--chances-only reads the injury reports: --reports DIR")

    lines, bio = lines_from_csv(args.from_csv) if args.from_csv else lines_from_db()
    positions = positions_from_csv(args.from_csv) if args.from_csv else positions_from_db()
    names = (names_from_csv(args.from_csv) if args.from_csv else names_from_db()) if args.reports else {}
    seasons = usable(lines)
    if len(seasons) < 3:
        print(f"need at least 3 usable seasons, have {seasons}", file=sys.stderr)
        return 1
    season_coeffs = SeasonCoefficients.from_json(json.loads(SEASON_COEFFICIENTS.read_text()))
    history = fitting.history_rows(lines, bio)

    if args.position_lift_only:
        doc = json.loads(OUT.read_text())
        committed = Coefficients.from_json(doc)
        lift, record = position_lift(lines, seasons, bio, positions, replace(committed, position_lift=0.0),
                                     history, season_coeffs, args.jobs)
        if not record.get("players_scored"):
            print("nothing written: the committed lift stays", file=sys.stderr)
            return 1
        doc["version"] = versioned(committed.version, "positions")
        doc["minutes"]["position_lift"] = lift
        doc["position_fit"] = {"fitted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                               "source": "csv" if args.from_csv else "nba.player_game_stats", **record}
        Path(args.out).write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({"version": doc["version"], "position_lift": lift, "position_fit": doc["position_fit"]}, indent=1))
        return 0

    if args.near_slope_only:
        doc = json.loads(OUT.read_text())
        committed = Coefficients.from_json(doc)
        near, half, record = near_slope(lines, seasons, positions, replace(committed, near_slope=None, near_half_life=0.0),
                                        history, season_coeffs, args.jobs)
        if not record.get("player_games_scored"):
            print("nothing written: the committed near slope stays", file=sys.stderr)
            return 1
        doc["version"] = versioned(committed.version, "near")
        doc["minutes"].pop("near_slope", None)
        doc["minutes"].pop("near_half_life", None)
        if near is not None:
            doc["minutes"]["near_slope"] = near
            doc["minutes"]["near_half_life"] = half
        doc["near_fit"] = {"fitted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                           "source": "csv" if args.from_csv else "nba.player_game_stats", **record}
        Path(args.out).write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({"version": doc["version"], "near_slope": near, "near_half_life": half,
                          "near_fit": doc["near_fit"]}, indent=1))
        return 0

    if args.near_prior_only:
        doc = json.loads(OUT.read_text())
        committed = Coefficients.from_json(doc)
        near, half, record = near_prior(lines, seasons, positions,
                                        replace(committed, near_prior_games=None, near_prior_half_life=0.0),
                                        history, season_coeffs, args.jobs)
        if not record.get("player_games_scored"):
            print("nothing written: the committed near weight stays", file=sys.stderr)
            return 1
        doc["version"] = versioned(committed.version, "prior")
        doc["minutes"].pop("near_prior_games", None)
        doc["minutes"].pop("near_prior_half_life", None)
        if near is not None:
            doc["minutes"]["near_prior_games"] = near
            doc["minutes"]["near_prior_half_life"] = half
        doc["near_prior_fit"] = {"fitted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                                 "source": "csv" if args.from_csv else "nba.player_game_stats", **record}
        Path(args.out).write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({"version": doc["version"], "near_prior_games": near, "near_prior_half_life": half,
                          "near_prior_fit": doc["near_prior_fit"]}, indent=1))
        return 0

    if args.near_rates_only:
        doc = json.loads(OUT.read_text())
        committed = Coefficients.from_json(doc)
        fitted, record = near_rates(lines, seasons, positions, committed, history, season_coeffs, args.jobs)
        if not record.get("player_games_scored"):
            print("nothing written: the committed near rates stay", file=sys.stderr)
            return 1
        doc["version"] = versioned(committed.version, "rates")
        doc.pop("near_rates", None)
        found = fitted.to_json().get("near_rates")
        if found is not None:
            doc["near_rates"] = found
        doc["near_rates_fit"] = {"fitted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                                 "source": "csv" if args.from_csv else "nba.player_game_stats", **record}
        Path(args.out).write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({"version": doc["version"], "near_rates": found, "near_rates_fit": doc["near_rates_fit"]},
                         indent=1))
        return 0

    if args.chances_only:
        doc = json.loads(OUT.read_text())
        committed = Coefficients.from_json(doc)
        fitted, record = play_chances(lines, seasons, names, args.reports, committed, history, season_coeffs, args.jobs)
        if not record:
            print("nothing written: the committed chances stay", file=sys.stderr)
            return 1
        doc["version"] = versioned(committed.version, "chances")
        found = {part: fitted.to_json()["games"][part] for part in ("role", "words", "second_nights")}
        doc["games"].update(found)
        doc["chance_fit"] = {"fitted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                             "source": "csv" if args.from_csv else "nba.player_game_stats", **record}
        Path(args.out).write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({"version": doc["version"], **found, "chance_fit": doc["chance_fit"]}, indent=1))
        return 0

    if args.returns_only:
        doc = json.loads(OUT.read_text())
        committed = Coefficients.from_json(doc)
        fitted, record = first_games_back(lines, seasons, positions, committed, history, season_coeffs, args.jobs)
        if not record:
            print("nothing written: the committed minutes of the first games back stay", file=sys.stderr)
            return 1
        doc["version"] = versioned(committed.version, "return")
        doc["minutes"].pop("return", None)
        found = fitted.to_json()["minutes"].get("return")
        if found is not None:
            doc["minutes"]["return"] = found
        doc["return_fit"] = {"fitted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                             "source": "csv" if args.from_csv else "nba.player_game_stats", **record}
        Path(args.out).write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({"version": doc["version"], "return": found, "return_fit": doc["return_fit"]}, indent=1))
        return 0

    mornings = 0
    for season in seasons:
        priors = fitting.season_priors(history, season, season_coeffs)
        ages = fitting.ages_for(history, season)
        ranked = fitting.last_season_ranks(history, season)
        sat_out = fitting.sat_out_season(lines, season)
        _BY_SEASON[season] = [
            fitting.build_sample(season, days, lines[season], priors, ages, ranked, sat_out)
            for days in fitting.CUTOFFS
        ]
        mornings += len(_BY_SEASON[season])
        print(f"{season_label(season)}: {len(lines[season])} lines, {len(priors)} projected, "
              f"{len(sat_out)} sat the season out", flush=True)

    backtest = None
    if not args.no_backtest:
        with Pool(max(1, args.jobs), initializer=_share, initargs=(_BY_SEASON,)) as pool:
            folds = pool.map(_fold, seasons)
        backtest = {
            "method": "each season scored by a fit on the others; the blend is the preseason projection and "
                      "this season's per-game line at ten games' weight, the projection's games share of the games left",
            "seasons": [season_label(s) for s in seasons],
            "scored_on": f"top {fitting.SAMPLE_TOP} by last season's fantasy points a game, "
                         f"{fitting.SAMPLE_GAMES}+ games each side of the morning",
            "by_days_after_opening_night": fitting.combine(folds),
            "fold_coefficients": {season_label(f["season"]): f["coefficients"] for f in folds},
        }

    coeffs = fitting.fit([s for season in seasons for s in _BY_SEASON[season]])
    # the near memory is not fitted here: its values were picked on the engine's replay
    # (features, engine/experiments/), and the steps below are fitted with it in the model
    committed = json.loads(OUT.read_text())
    coeffs = fitting.remembering(coeffs, Coefficients.from_json(committed))
    lift, position_fit = position_lift(lines, seasons, bio, positions, coeffs, history, season_coeffs, args.jobs)
    coeffs = replace(coeffs, position_lift=lift)
    near, half, near_fit = near_slope(lines, seasons, positions, coeffs, history, season_coeffs, args.jobs)
    coeffs = replace(coeffs, near_slope=near, near_half_life=half if near is not None else 0.0)
    near_weight, weight_half, near_prior_fit = near_prior(lines, seasons, positions, coeffs, history, season_coeffs,
                                                          args.jobs)
    coeffs = replace(coeffs, near_prior_games=near_weight,
                     near_prior_half_life=weight_half if near_weight is not None else 0.0)
    coeffs, near_rates_fit = near_rates(lines, seasons, positions, coeffs, history, season_coeffs, args.jobs)
    coeffs, chance_fit = chances_or_committed(committed, lines, seasons, names, args.reports, coeffs,
                                              history, season_coeffs, args.jobs)
    coeffs, return_fit = first_games_back(lines, seasons, positions, coeffs, history, season_coeffs, args.jobs)
    version = f"live-{season_label(seasons[-1] + 1)}-{date.today().isoformat()}"
    doc = {
        "version": version,
        "fitted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "fitted_on": {
            "seasons": [season_label(s) for s in seasons], "mornings": mornings,
            "days_after_opening_night": list(fitting.CUTOFFS),
            "source": "csv" if args.from_csv else "nba.player_game_stats",
            "season_projection": season_coeffs.version,
        },
        **{k: v for k, v in coeffs.to_json().items() if k != "version"},
        "position_fit": position_fit,
        "near_fit": near_fit,
        "near_prior_fit": near_prior_fit,
        "near_rates_fit": near_rates_fit,
        "near_memory_fit": committed.get("near_memory_fit"),
        "chance_fit": chance_fit,
        "return_fit": return_fit,
        "backtest": backtest,
    }
    Path(args.out).write_text(json.dumps(doc, indent=1) + "\n")
    print(json.dumps({"version": version, "minutes": doc["minutes"], "usage_slope": doc["usage_slope"],
                      "development": doc["development"], "prior_weights": doc["prior_weights"],
                      "backtest": (backtest or {}).get("by_days_after_opening_night")}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
