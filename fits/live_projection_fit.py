"""
Fitting and backtesting the live projection (fits/live_projection_model.py, the
Python copy of the model the pricing engine holds).

Pure: box scores and preseason projections in, coefficients or metrics out.
`scripts/fit_live_projection.py` is the entry point; it reads
nba.player_game_stats (or a directory of CSVs) and writes
`static/live_projection_coefficients.json`.

**What a season teaches.** Each past season is stopped on three mornings (26,
45 and 70 days after opening night). On each, the model sees what it would have
seen that day, the box scores so far and the preseason projection, and the rest
of the season is what it is scored on. One piece of hindsight goes in: a
projected player who had not played yet is placed on the team he later debuted
for, which the day's rosters would have said and the box scores cannot.

**The preseason projection** of a past season is the statistical half of the
one the board uses (fits/projection_model.py, three seasons of history). ESPN's
half was never archived.

**Fitted in this order,** each on the players with at least five games before
the morning and ten after it:

1. *Games.* For every regular, by how many games he had just missed: whether he
   played each of his team's next seventy, which is the curve; and the share of
   games he played once back, with a least-squares lean of that share on his
   projected games and on this season's attendance.
2. *Prior weights.* For each per-minute volume and each shooting percentage, the
   weight of the projection that best predicts the rest of the season, from a
   grid. Weights within `TOLERANCE` of the best are ties, and the tie goes to
   the smallest: where the backtest cannot separate two weights, this season's
   games win.
3. *Minutes.* The projection's weight in games, the half-life, the situation
   slope and how long it outweighs a player's own games, by coordinate descent
   on the error in minutes.
4. *Usage and development,* on the error in fantasy points a game.
5. *Position lift,* last and with the rest held: how much more a vacated
   minute counts for a teammate close to the missing regular's position, on
   the error in minutes in each team's next game when a regular sits it out
   (`fit_position_lift`). It is fitted only on seasons where nearly every
   minute was played by a player whose position nba.players knows, and the
   other steps and the backtest run without it.
6. *Near slope,* after the lift and on the same mornings: the situation slope
   for each team's next game and how fast it fades to the season's, on the
   error in minutes in each of its next ten games (`fit_near_slope`). The
   season's slope (step 3) is fitted on minutes over the rest of the season,
   where a known absence is a small part of what moves a player; game by game
   the best slope is about 0.10 for the next game and falls to the season's
   within a few. The backtest runs without it.
7. *Near weight of the projection,* last: the projection's weight on minutes
   for each team's next game and how fast it grows back to the season's
   (`fit_near_prior`). The season's weight (step 3) is the best single one for
   the rest of the season; game by game the best is a fraction of a game for
   the next one and reaches the season's some thirty games out, because the
   minutes a player has been getting say more about tonight than the
   projection does. The mornings are steps 5 and 6's days in every season and
   the season's first two weeks beside them (`LEVEL_DAYS`), and the players
   every projected one with a game this season, since the weight moves the ones
   with few games most. The near weight is the one with the smallest error in
   minutes in the next game, where it is the whole weight. The half-life is the
   one with the smallest error over the next ten games. Both errors are
   squared, because a price needs the minutes he plays on average: the smallest
   plain error leaves his odd nights out, and picks half the weight or less.
   Both are picked among the pairs the rest of the season cannot tell from the
   season's weight: the published line's minutes, on the mornings and players
   of steps 2 to 4 with the lift and the near slope in as they are published,
   within `TOLERANCE`. A slower fade reads the next games a little better
   still and costs the season's price. The backtest runs without it.
8. *Near rates,* after everything else: what a player does per minute now,
   against what he is expected to do over the rest of the season
   (`fit_near_level`, `fit_rates_half_life`). Two things part the two. A young
   player's growth (step 4) is fitted on the rest of the season and mostly has
   not happened by the next game, so tonight's has its own, by the same buckets.
   And the league as a whole plays above or below its preseason projections, by
   a stat or by all of them, in a way that shows within weeks and is not any one
   player's: the projection's part of each near rate is taken at the league's
   level so far this season (`league_level`), and how many minutes of league
   play it takes before that level counts half is fitted. Both on the error in
   fantasy points in each team's next game, where the near rates are taken
   whole. How many days it takes them to close half of the way to the season's
   is a trade: the longer, the better the next ten games read and the worse the
   rest of the season does. The pick is the one that gains the most over the two
   together, each error counted as a share of its own at the season's rates
   everywhere, among those the rest of the season cannot tell from them
   (`TOLERANCE`). The backtest runs without it.
9. *How sure a chance may be,* on the seasons whose NBA injury reports are at
   hand: a bench player's share of a regular's games, and what the reports say
   of a next game without putting him in doubt. It has its own module,
   fits/live_projection_chances.py. The backtest runs without it.
10. *The first games back,* last: the part of his minutes a player is short of
   when he comes back from an absence, by the minutes he usually plays and the
   games he missed, and how fast it goes. It has its own module,
   fits/live_projection_returns.py, and is kept only while the rest of the
   season's points a game stay within `TOLERANCE`. The backtest runs without it.

**One part of the model is not fitted here:** how much more his newest games
count for the games just ahead (`near_memory` and the two beside it). Its values
were picked on the engine's replay, every night of eight seasons priced twice
(features, engine/experiments/). A full fit carries the committed ones over
(`remembering`), and every step from the minutes' lift on measures the model
with them in.

**The backtest** (`leave_one_out`) refits everything on seven seasons and scores
the eighth, for each season in turn, against the blend it replaces: the same
projection and this season's per-game line at ten games' weight, with the
projection's games share applied to the games left (backend
`services.draft_in_season`).
"""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from typing import Iterable, Mapping, Optional, Sequence

from fits.live_projection_model import (
    BUCKETS,
    DEVELOPING,
    HORIZON,
    PCT_PAD,
    LEAGUE_PCT,
    PRE_DEBUT,
    SHOOTING,
    USAGE_LINE_KEYS,
    VOLUME_KEYS,
    Coefficients,
    Morning,
    Outlook,
    PlayerState,
    Positions,
    _with_twos,
    average_line,
    bucket,
    build_morning,
    development_bucket,
    generic_prior,
    league_level,
    minutes_for,
    outlooks,
    prior_share,
    prior_totals,
    project_player,
    rates_of,
    role_of,
    usage_factor,
)
from fits.projection_fit import POINTS, _least_squares, _spearman
from fits.projection_model import cell_means, role_cells, statistical_line
from services.live_projection_shapes import LINE_KEYS, Availability, BoxLine, Prior
from services.projection_shapes import Coefficients as SeasonCoefficients
from services.projection_shapes import HistoryRow

CUTOFFS: tuple[int, ...] = (26, 45, 70)
TOLERANCE = 0.002
MIN_BEFORE, MIN_AFTER = 5, 10               # games each side of the morning, to be fitted on
BLEND_GAMES = 10.0                          # the blend this replaces (backend SEASON_PRIOR_GAMES)
BOARD = 156                                 # twelve teams of thirteen
SAMPLE_TOP, SAMPLE_GAMES = 200, 10          # the players the blend was fitted and scored on

GRID_VOLUME = (50, 100, 150, 200, 300, 400, 600, 800, 1200, 1800, 2700, 4000)
GRID_SHOOTING = (25, 50, 100, 150, 200, 300, 450, 700, 1000, 1500, 2500)
GRID_MINUTES = {
    "minutes_prior_games": (1, 2, 3, 4, 5, 6, 8),
    "minutes_half_life": (4, 6, 8, 10, 14, 20, 40),
    "situation_slope": (0.0, 0.02, 0.04, 0.06, 0.08, 0.10, 0.13),
    "own_slope_ridge": (0.0, 2000.0, 5000.0, 10000.0, 20000.0, 50000.0),
}
GRID_USAGE = (0.0, 0.0015, 0.003, 0.0045, 0.006)
GRID_DEVELOPMENT = (0.0, 0.01, 0.02, 0.03, 0.04, 0.06, 0.08)

START = Coefficients(
    plays=(), played_once_back=(), lean_prior_share=0.0, lean_attendance=0.0,
    mean_prior_share=0.0, mean_attendance=0.0,
    minutes_prior_games=3.0, minutes_half_life=10.0, situation_slope=0.08, own_slope_ridge=8000.0,
    usage_slope=0.003, development={},
    prior_weights={k: 400.0 for k in VOLUME_KEYS} | {"fg2": 300.0, "fg3": 300.0, "ft": 150.0},
)


def fpts(line: Mapping[str, float]) -> float:
    return sum(w * line.get(k, 0.0) for k, w in POINTS.items())


# ---- the preseason projection of a past season -------------------------------------------


def history_rows(
    lines_by_season: Mapping[int, Sequence[BoxLine]],
    bio: Mapping[tuple[int, int], tuple[Optional[float], Optional[int]]],
) -> dict[int, list[HistoryRow]]:
    """Season totals from box scores, shaped as nba.player_history rows.

    `bio` is (player, season) -> (age that season, first NBA season). A line's
    stats may carry oreb and dreb beside the line's own keys: the role cells of
    the preseason projection read them.
    """
    keys = LINE_KEYS + ("oreb", "dreb")
    out: dict[int, list[HistoryRow]] = {}
    for season, lines in lines_by_season.items():
        acc: dict[int, dict[str, float]] = {}
        for l in lines:
            a = acc.setdefault(l.player_id, {"gp": 0.0, "min": 0.0})
            a["gp"] += 1
            a["min"] += l.minutes
            for k in keys:
                a[k] = a.get(k, 0.0) + float(l.stats.get(k, 0.0))
        for pid, a in acc.items():
            age, first = bio.get((pid, season), (None, None))
            out.setdefault(pid, []).append(HistoryRow(
                player_id=pid, season=season, gp=int(a["gp"]), minutes=a["min"],
                totals={k: a.get(k, 0.0) for k in keys}, age=age, from_year=first,
            ))
    return out


def season_priors(
    history: Mapping[int, Sequence[HistoryRow]], target: int, coeffs: SeasonCoefficients
) -> dict[int, Prior]:
    """The statistical preseason projection of the season starting `target`, per player."""
    window = {pid: [r for r in rows if target - 3 <= r.season <= target - 1 and r.minutes > 0]
              for pid, rows in history.items()}
    window = {pid: rows for pid, rows in window.items() if rows}
    cells = role_cells(window)
    by_cell, league = cell_means(window, cells, target - 1)
    out: dict[int, Prior] = {}
    for pid, rows in window.items():
        p = statistical_line(rows, target, coeffs, by_cell.get(cells.get(pid), league))
        if p is not None:
            out[pid] = Prior(minutes=p.minutes, games=p.games, per_game={k: p.per_game[k] for k in LINE_KEYS})
    return out


def ages_for(history: Mapping[int, Sequence[HistoryRow]], target: int) -> dict[int, float]:
    """Each player's age in the season starting `target`, from the season before."""
    out: dict[int, float] = {}
    for pid, rows in history.items():
        for r in rows:
            if r.season == target - 1 and r.age is not None:
                out[pid] = r.age + 1.0
    return out


def last_season_ranks(history: Mapping[int, Sequence[HistoryRow]], target: int) -> dict[int, int]:
    """Players by last season's fantasy points a game, best first: who the blend was scored on."""
    per_game = {
        pid: fpts(r.totals) / r.gp
        for pid, rows in history.items() for r in rows if r.season == target - 1 and r.gp > 0
    }
    return {pid: i for i, pid in enumerate(sorted(per_game, key=lambda p: -per_game[p]))}


def sat_out_season(
    lines_by_season: Mapping[int, Sequence[BoxLine]], season: int
) -> dict[int, str]:
    """Players with no game in `season` who played the season before and the
    season after, and the team they last played for: a year lost to injury far
    more often than anything else. The box scores cannot tell a player on a
    roster and hurt from one out of the league, and this is the nearest they get."""
    if season - 1 not in lines_by_season or season + 1 not in lines_by_season:
        return {}
    played = {l.player_id for l in lines_by_season[season]}
    came_back = {l.player_id for l in lines_by_season[season + 1]}
    last: dict[int, tuple[date, str]] = {}
    for l in lines_by_season[season - 1]:
        if l.player_id not in last or l.game_date >= last[l.player_id][0]:
            last[l.player_id] = (l.game_date, l.team)
    return {pid: team for pid, (_day, team) in last.items() if pid not in played and pid in came_back}


# ---- samples: one morning of one past season ------------------------------------------------


@dataclass(frozen=True)
class After:
    """What a player did from the morning on."""

    games: int
    minutes: float
    totals: Mapping[str, float]

    def per_game(self, key: str) -> float:
        return (self.minutes if key == "min" else self.totals.get(key, 0.0)) / self.games


@dataclass
class Sample:
    season: int
    days: int
    morning: Morning
    after: dict[int, After]
    back_on: dict[int, date]                    # the day each player next played
    played_on: dict[int, set[date]]             # every day he played from the morning on
    ranked: dict[int, int]
    looks: dict[int, Outlook] = field(default_factory=dict)

    def attach(self, coeffs: Coefficients) -> "Sample":
        self.looks = outlooks(self.morning, coeffs)
        return self


def build_sample(
    season: int,
    days: int,
    lines: Sequence[BoxLine],
    priors: Mapping[int, Prior],
    ages: Optional[Mapping[int, float]] = None,
    ranked: Optional[Mapping[int, int]] = None,
    sat_out: Optional[Mapping[int, str]] = None,
    positions: Optional[Positions] = None,
) -> Sample:
    """`season` as it stood `days` after opening night, and what came after.

    `sat_out` is projected players who missed the whole season and the team they
    belonged to (see `sat_out_season`): without them every player who has not
    played yet would be one who is about to, and the return curve of that bucket
    would promise a return to players who are out for the year.

    `positions` weighs each missing regular's minutes as production does. The fit's
    own steps (2 to 4) and the backtest leave it out, and with it the lift.
    """
    cutoff = min(l.game_date for l in lines) + timedelta(days=days)
    later = sorted((l for l in lines if l.game_date >= cutoff), key=lambda l: (l.game_date, l.game_id))
    seen = {l.player_id for l in lines if l.game_date < cutoff}
    ahead: dict[str, set[date]] = {}
    after: dict[int, dict] = {}
    back_on: dict[int, date] = {}
    played_on: dict[int, set[date]] = {}
    debut: dict[int, str] = {}
    for l in later:
        ahead.setdefault(l.team, set()).add(l.game_date)
        played_on.setdefault(l.player_id, set()).add(l.game_date)
        a = after.setdefault(l.player_id, {"games": 0, "minutes": 0.0, "totals": {k: 0.0 for k in LINE_KEYS}})
        a["games"] += 1
        a["minutes"] += l.minutes
        for k in LINE_KEYS:
            a["totals"][k] += float(l.stats.get(k, 0.0))
        if l.player_id not in back_on:
            back_on[l.player_id] = l.game_date
            if l.player_id not in seen and l.player_id in priors:
                debut[l.player_id] = l.team
    everyone = {l.player_id for l in lines}
    for pid, team in (sat_out or {}).items():
        if pid not in everyone and pid in priors:
            debut[pid] = team
    morning = build_morning(
        lines, priors, {team: sorted(d) for team, d in ahead.items()}, cutoff, teams=debut, ages=ages,
        positions=positions,
    )
    return Sample(
        season=season, days=days, morning=morning,
        after={pid: After(a["games"], a["minutes"], a["totals"]) for pid, a in after.items()},
        back_on=back_on, played_on=played_on, ranked=dict(ranked or {}),
    )


# ---- games --------------------------------------------------------------------------------------


CURVE_MIN_PLAYERS = 30          # a point of a curve measured on fewer is carried from the one before
CURVE_SMOOTH = 2                # games each side averaged into a point


def fit_games(samples: Iterable[Sample], coeffs: Coefficients = START) -> Coefficients:
    """The curves (who plays the k-th game from now), the share played once back and its two leans."""
    did = [[0.0] * (HORIZON + 1) for _ in range(BUCKETS)]
    n_at = [[0.0] * (HORIZON + 1) for _ in range(BUCKETS)]
    played = [0.0] * BUCKETS
    could = [0.0] * BUCKETS
    X: list[list[float]] = []
    y: list[float] = []
    for s in samples:
        for team, members in s.morning.rosters.items():
            days = s.morning.ahead.get(team, [])
            reach = min(len(days), HORIZON)
            for m in members:
                b = PRE_DEBUT if m.pre else bucket(m.streak)
                # A slot is the days up to one of this team's games since its
                # game before: a game he played for another team (after a
                # trade) fills the slot it falls in, at most one a slot.
                on = sorted(s.played_on.get(m.player_id, ()))
                before = 0
                for j in range(1, reach + 1):
                    upto = bisect_right(on, days[j - 1])
                    n_at[b][j] += 1
                    if upto > before:
                        did[b][j] += 1
                    before = upto
                back = s.back_on.get(m.player_id)
                if back is None:
                    continue
                # the game of this team's he is back for, counted from 1
                k = max(bisect_right(days, back), 1)
                if k > len(days):
                    continue
                left = len(days) - k + 1
                got = min(s.after[m.player_id].games if m.player_id in s.after else 0, left)
                could[b] += left
                played[b] += got
                state = s.morning.players.get(m.player_id)
                if state is not None and state.prior is not None and state.n >= MIN_BEFORE:
                    X.append([1.0, prior_share(state.prior), state.n / max(state.team_played, 1)])
                    y.append(got / left)
    overall = sum(played) / sum(could) if sum(could) else 0.8
    once_back = [played[b] / could[b] if could[b] else overall for b in range(BUCKETS)]
    plays: list[list[float]] = []
    for b in range(BUCKETS):
        measured = [0.0] * (HORIZON + 1)
        last = once_back[b] if b == 0 else 0.0
        for j in range(1, HORIZON + 1):
            if n_at[b][j] >= CURVE_MIN_PLAYERS:
                last = did[b][j] / n_at[b][j]
            measured[j] = last
        row = [0.0] * (HORIZON + 1)
        for j in range(1, HORIZON + 1):
            half = min(CURVE_SMOOTH, j - 1, HORIZON - j)
            window = measured[j - half:j + half + 1]
            row[j] = sum(window) / len(window)
        plays.append(row)
    beta = _least_squares(X, y) if X else [overall, 0.0, 0.0]
    n = max(len(X), 1)
    return replace(
        coeffs,
        plays=tuple(tuple(r) for r in plays), played_once_back=tuple(once_back),
        lean_prior_share=beta[1], lean_attendance=beta[2],
        mean_prior_share=sum(r[1] for r in X) / n, mean_attendance=sum(r[2] for r in X) / n,
    )


# ---- skill, role -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Record:
    """One player on one morning, with what he did after it."""

    sample: Sample
    state: PlayerState
    look: Outlook
    after: After
    generic: Optional[Mapping[str, float]]

    @property
    def in_sample(self) -> bool:
        """Scored the way the blend was: top 200 by last season's line, ten games each side."""
        return (self.sample.ranked.get(self.state.player_id, 10 ** 6) < SAMPLE_TOP
                and self.state.n >= SAMPLE_GAMES and self.after.games >= SAMPLE_GAMES)


def records(samples: Iterable[Sample], fitted_on: bool = True) -> list[Record]:
    """Every projected player with a line after the morning; `fitted_on` keeps
    those with enough games on both sides to be fitted on."""
    out: list[Record] = []
    for s in samples:
        generic = generic_prior(s.morning)
        for pid, state in s.morning.players.items():
            after = s.after.get(pid)
            if state.prior is None or after is None or pid not in s.looks:
                continue
            if fitted_on and not (state.n >= MIN_BEFORE and after.games >= MIN_AFTER):
                continue
            out.append(Record(sample=s, state=state, look=s.looks[pid], after=after, generic=generic))
    return out


def _smallest_within(grid: Sequence[float], losses: Sequence[float]) -> float:
    best = min(losses)
    return float(next(g for g, loss in zip(grid, losses) if loss <= best * (1.0 + TOLERANCE)))


def fit_prior_weights(pool: Sequence[Record]) -> dict[str, float]:
    """One weight of the projection per stat: minutes for the per-minute volumes,
    attempts for the percentages, scored on the rest of the season's rate."""
    season = [_with_twos(r.state.totals) for r in pool]
    prior = [prior_totals(r.state.prior) for r in pool]
    after = [_with_twos(dict(r.after.totals)) for r in pool]
    after_min = [max(r.after.minutes, 1.0) for r in pool]
    weights: dict[str, float] = {}
    for k in VOLUME_KEYS:
        losses = []
        for g in GRID_VOLUME:
            loss = 0.0
            for s, p, a, m in zip(season, prior, after, after_min):
                rate = (s[k] + g * p[k] / max(p["min"], 1.0)) / (s["min"] + g)
                loss += m * (rate - a[k] / m) ** 2
            losses.append(loss / sum(after_min))
        weights[k] = _smallest_within(GRID_VOLUME, losses)
    for name, (made, tried) in SHOOTING.items():
        rows = [(s, p, a) for s, p, a in zip(season, prior, after) if a[tried] > 0]
        total = sum(a[tried] for _s, _p, a in rows)
        losses = []
        for g in GRID_SHOOTING:
            loss = 0.0
            for s, p, a in rows:
                before = (p[made] + PCT_PAD * LEAGUE_PCT[name]) / (p[tried] + PCT_PAD)
                pct = (s[made] + g * before) / (s[tried] + g)
                loss += a[tried] * (pct - a[made] / a[tried]) ** 2
            losses.append(loss / total)
        weights[name] = _smallest_within(GRID_SHOOTING, losses)
    return weights


def _minutes_error(pool: Sequence[Record], coeffs: Coefficients) -> float:
    total = 0.0
    for r in pool:
        minutes = minutes_for(role_of(r.state, coeffs), r.state, r.look.average(r.look.missing), coeffs)
        total += abs(minutes - r.after.minutes / r.after.games)
    return total / len(pool)


def fit_minutes(pool: Sequence[Record], coeffs: Coefficients, sweeps: int = 2) -> Coefficients:
    """Coordinate descent over the four minutes coefficients. For the projection's
    weight and the half-life a tie goes to this season: the smaller value."""
    for _ in range(sweeps):
        for name, grid in GRID_MINUTES.items():
            losses = [_minutes_error(pool, replace(coeffs, **{name: float(g)})) for g in grid]
            if name in ("minutes_prior_games", "minutes_half_life"):
                pick = _smallest_within(grid, losses)
            else:
                pick = float(grid[losses.index(min(losses))])
            coeffs = replace(coeffs, **{name: pick})
    return coeffs


def _fpts_error(pool: Sequence[Record], coeffs: Coefficients) -> float:
    total = 0.0
    for r in pool:
        _minutes, line = average_line(r.state, r.look, coeffs, r.generic)
        total += abs(fpts(line) - fpts(r.after.totals) / r.after.games)
    return total / len(pool)


def fit_usage_and_development(pool: Sequence[Record], coeffs: Coefficients) -> Coefficients:
    losses = [_fpts_error(pool, replace(coeffs, usage_slope=u)) for u in GRID_USAGE]
    coeffs = replace(coeffs, usage_slope=GRID_USAGE[losses.index(min(losses))])
    development: dict[str, float] = {}
    for name in ("u22", "u24"):
        young = [r for r in pool if development_bucket(r.state.age) == name]
        if len(young) < 40:
            continue
        losses = [_fpts_error(young, replace(coeffs, development=development | {name: d})) for d in GRID_DEVELOPMENT]
        development[name] = GRID_DEVELOPMENT[losses.index(min(losses))]
    return replace(coeffs, development=development)


def fit(samples: Sequence[Sample]) -> Coefficients:
    """Every coefficient, from `samples`. Leaves each sample's outlooks attached."""
    coeffs = fit_games(samples)
    for s in samples:
        s.attach(coeffs)
    pool = records(samples)
    coeffs = replace(coeffs, prior_weights=fit_prior_weights(pool))
    coeffs = fit_minutes(pool, coeffs)
    return fit_usage_and_development(pool, coeffs)


# ---- the backtest -------------------------------------------------------------------------------------


def remembering(coeffs: Coefficients, committed: Coefficients) -> Coefficients:
    """`coeffs` with the near memory as `committed` has it: it is picked on the engine's replay, not fitted here."""
    return replace(coeffs, near_memory=committed.near_memory, near_memory_half_life=committed.near_memory_half_life,
                   near_memory_regular=committed.near_memory_regular)


def blend_line(state: PlayerState, games: float = BLEND_GAMES) -> dict[str, float]:
    """The line this model replaces: the projection and this season's per-game
    line, the projection worth `games` games."""
    n = state.n
    out = {k: (state.totals.get(k, 0.0) + games * state.prior.per_game.get(k, 0.0)) / (n + games) for k in LINE_KEYS}
    out["min"] = (state.totals.get("min", 0.0) + games * state.prior.minutes) / (n + games)
    return out


def seat_value(per_game: float, games: float, team_games: float, replacement: float) -> float:
    """What a roster seat is worth with him in it: his games at his line, and the
    games he misses at a replacement's (never more than his own)."""
    return per_game * games + min(per_game, replacement) * max(team_games - games, 0.0)


def _mean(values: Sequence[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def score(samples: Sequence[Sample], coeffs: Coefficients) -> dict:
    """The live projection against the blend on `samples` (outlooks attached)."""
    errors: dict[str, list[float]] = {k: [] for k in ("prior", "season", "blend", "live")}
    stat_blend: dict[str, list[float]] = {}
    stat_live: dict[str, list[float]] = {}
    boards: list[dict[str, float]] = []
    for s in samples:
        rows = []
        level = league_level(s.morning, coeffs)
        for r in records([s], fitted_on=False):
            live = project_player(r.state, r.look, s.morning.ahead.get(r.state.team, []), coeffs, r.generic, level=level)
            blend = blend_line(r.state)
            left = len(s.morning.ahead.get(r.state.team, []))
            actual = fpts(r.after.totals)
            rows.append({
                "n": r.state.n, "left": left, "after": r.after.games, "actual": actual,
                "blend": fpts(blend), "blend_games": prior_share(r.state.prior) * left,
                "live": fpts(live.per_game), "live_games": live.games,
            })
            if not r.in_sample:
                continue
            per_game = actual / r.after.games
            errors["prior"].append(abs(fpts(r.state.prior.per_game) - per_game))
            errors["season"].append(abs(fpts(r.state.totals) / r.state.n - per_game))
            errors["blend"].append(abs(fpts(blend) - per_game))
            errors["live"].append(abs(fpts(live.per_game) - per_game))
            for k in ("min", "pts", "reb", "ast", "stl", "blk", "tov", "fg3m"):
                want = r.after.per_game(k)
                stat_blend.setdefault(k, []).append(abs(blend[k] - want))
                stat_live.setdefault(k, []).append(abs((live.minutes if k == "min" else live.per_game[k]) - want))
            for name, made, tried in (("fg_pct", "fgm", "fga"), ("ft_pct", "ftm", "fta")):
                if r.after.totals[tried] > 0:
                    want = r.after.totals[made] / r.after.totals[tried]
                    stat_blend.setdefault(name, []).append(abs(blend[made] / max(blend[tried], 1e-9) - want))
                    stat_live.setdefault(name, []).append(
                        abs(live.per_game[made] / max(live.per_game[tried], 1e-9) - want))
        # players of this morning's projection who never played again are on the board with nothing after
        for pid, state in s.morning.players.items():
            if state.prior is None or pid in s.after or pid not in s.looks:
                continue
            left = len(s.morning.ahead.get(state.team, []))
            live = project_player(state, s.looks[pid], s.morning.ahead.get(state.team, []), coeffs, level=level)
            rows.append({"n": state.n, "left": left, "after": 0, "actual": 0.0,
                         "blend": fpts(blend_line(state)), "blend_games": prior_share(state.prior) * left,
                         "live": fpts(live.per_game), "live_games": live.games})
        boards.append(_board(rows))
    count = len(errors["live"])
    out = {
        "players": count,
        "fpts_pg_mae": {k: round(_mean(v), 3) for k, v in errors.items()},
        "per_stat_mae": {k: {"blend": round(_mean(stat_blend[k]), 4), "live": round(_mean(stat_live[k]), 4)}
                         for k in stat_blend},
    }
    for key in boards[0] if boards else ():
        out[key] = round(_mean([b[key] for b in boards]), 4)
    return out


def _board(rows: Sequence[Mapping[str, float]]) -> dict[str, float]:
    """Two orders of one morning's players against what the rest of the season was worth."""
    def replacement(key: str) -> float:
        ranked = sorted((r[key] for r in rows if r["n"] >= MIN_BEFORE), reverse=True)
        return ranked[BOARD] if len(ranked) > BOARD else 0.0

    level = replacement("blend")
    blend_order = [r["blend"] * r["blend_games"] for r in rows]
    live_level = replacement("live")
    live_order = [seat_value(r["live"], r["live_games"], r["left"], live_level) for r in rows]
    over = [r["actual"] - level * r["after"] for r in rows]             # value over a replacement
    worth = [max(v, 0.0) for v in over]
    points = [r["actual"] for r in rows]

    def top(order: Sequence[float], size: int = BOARD) -> list[int]:
        return sorted(range(len(order)), key=lambda i: -order[i])[:size]

    best_over = sum(sorted(worth, reverse=True)[:BOARD]) or 1.0
    best_points = sum(sorted(points, reverse=True)[:BOARD]) or 1.0
    union = sorted(set(top(blend_order, 200)) | set(top(live_order, 200)))
    return {
        "board_value_blend": sum(worth[i] for i in top(blend_order)) / best_over,
        "board_value_live": sum(worth[i] for i in top(live_order)) / best_over,
        "board_points_blend": sum(points[i] for i in top(blend_order)) / best_points,
        "board_points_live": sum(points[i] for i in top(live_order)) / best_points,
        "board_rho_blend": _spearman([blend_order[i] for i in union], [over[i] for i in union]),
        "board_rho_live": _spearman([live_order[i] for i in union], [over[i] for i in union]),
        "games_mae_blend": _mean([abs(rows[i]["blend_games"] - rows[i]["after"]) for i in union]),
        "games_mae_live": _mean([abs(rows[i]["live_games"] - rows[i]["after"]) for i in union]),
    }


def leave_one_out(by_season: Mapping[int, Sequence[Sample]]) -> dict:
    """Fit on every season but one and score that one, for each season in turn.
    Returns the scores by days after opening night, each season weighted by its players."""
    folds = [hold_out(by_season, season) for season in sorted(by_season)]
    return combine(folds)


def hold_out(by_season: Mapping[int, Sequence[Sample]], season: int) -> dict:
    """One fold: fitted without `season`, scored on it."""
    train = [s for y, group in by_season.items() if y != season for s in group]
    coeffs = fit(train)
    out: dict = {"season": season, "by_days": {}}
    for s in by_season[season]:
        s.attach(coeffs)
        out["by_days"][s.days] = score([s], coeffs)
    out["coefficients"] = {k: v for k, v in coeffs.to_json().items() if k != "games"}
    return out


def combine(folds: Sequence[Mapping]) -> dict:
    out: dict = {}
    days = sorted({d for f in folds for d in f["by_days"]})
    for d in days:
        parts = [f["by_days"][d] for f in folds if d in f["by_days"]]
        players = sum(p["players"] for p in parts)

        def weighted(pick) -> float:
            return round(sum(pick(p) * p["players"] for p in parts) / max(players, 1), 4)

        entry: dict = {
            "players": players,
            "fpts_pg_mae": {k: weighted(lambda p, k=k: p["fpts_pg_mae"][k]) for k in ("prior", "season", "blend", "live")},
            "per_stat_mae": {k: {m: weighted(lambda p, k=k, m=m: p["per_stat_mae"][k][m]) for m in ("blend", "live")}
                             for k in parts[0]["per_stat_mae"]},
            "by_season": {str(f["season"]): {m: f["by_days"][d]["fpts_pg_mae"][m] for m in ("blend", "live")}
                          for f in folds if d in f["by_days"]},
        }
        for key in parts[0]:
            if key.startswith(("board_", "games_mae_")):
                entry[key] = round(_mean([p[key] for p in parts]), 4)
        out[str(d)] = entry
    return out


# ---- position lift --------------------------------------------------------------------------------

GRID_POSITION_LIFT = (0.0, 0.25, 0.5, 0.75, 1.0, 1.25, 1.5)
NEAR_GAMES = 10                             # each team's games after the morning the near slope is scored on
POSITION_DAYS = tuple(range(14, 155, 7))    # mornings, in days after opening night
# and from the first ones, when a player has few games to read and the league's level is youngest
LEVEL_DAYS = (3, 5, 7, 10, *POSITION_DAYS)
POSITION_COVERAGE = 0.85                    # share of a season's minutes by players with a known position


def position_coverage(lines: Sequence[BoxLine], positions: Mapping[int, str]) -> float:
    """The share of a season's minutes played by players whose position is known."""
    total = sum(l.minutes for l in lines)
    known = sum(l.minutes for l in lines if positions.get(l.player_id))
    return known / total if total else 0.0


@dataclass
class NextGames:
    """A morning of a past season and each team's next game after it: who of
    its regulars sat that game out, and the minutes of everyone who played it."""

    season: int
    days: int
    lines: Sequence[BoxLine]
    priors: Mapping[int, Prior]
    ahead: dict[str, list[date]]
    cutoff: date
    teams: dict[int, str]
    ages: Mapping[int, float]
    out: dict[int, Availability]
    played: dict[str, dict[int, float]]         # team -> player -> minutes in its next game
    ahead_played: dict[str, list[dict[int, float]]] = field(default_factory=dict)   # its next NEAR_GAMES, the same
    ahead_points: dict[str, list[dict[int, float]]] = field(default_factory=dict)   # and everyone's fantasy points in them

    def morning(self, positions: Positions) -> Morning:
        return build_morning(self.lines, self.priors, self.ahead, self.cutoff, teams=self.teams, ages=self.ages,
                             positions=positions)


def build_next_games(
    season: int,
    days: int,
    lines: Sequence[BoxLine],
    priors: Mapping[int, Prior],
    ages: Optional[Mapping[int, float]] = None,
    sat_out: Optional[Mapping[int, str]] = None,
) -> NextGames:
    """`season` as it stood `days` after opening night, with each team's next
    game: the regulars who sat it out go in as ruled out of it, as the
    availability feed would have them on the morning."""
    sample = build_sample(season, days, lines, priors, ages, sat_out=sat_out)
    cutoff = sample.morning.as_of
    first: dict[str, str] = {}                  # team -> its next game's id
    order: dict[str, list[str]] = {}            # team -> its next NEAR_GAMES games' ids, in order
    for l in sorted((l for l in lines if l.game_date >= cutoff), key=lambda l: (l.game_date, l.game_id)):
        first.setdefault(l.team, l.game_id)
        games = order.setdefault(l.team, [])
        if l.game_id not in games and len(games) < NEAR_GAMES:
            games.append(l.game_id)
    played: dict[str, dict[int, float]] = {}
    ahead_played: dict[str, list[dict[int, float]]] = {team: [{} for _ in games] for team, games in order.items()}
    ahead_points: dict[str, list[dict[int, float]]] = {team: [{} for _ in games] for team, games in order.items()}
    for l in lines:
        if first.get(l.team) == l.game_id:
            played.setdefault(l.team, {})[l.player_id] = float(l.minutes)
        games = order.get(l.team, ())
        if l.game_id in games:
            ahead_played[l.team][games.index(l.game_id)][l.player_id] = float(l.minutes)
            ahead_points[l.team][games.index(l.game_id)][l.player_id] = fpts(l.stats)
    out: dict[int, Availability] = {}
    for team, members in sample.morning.rosters.items():
        for m in members:
            if team in played and m.player_id not in played[team]:
                out[m.player_id] = Availability(out_next=True)
    debut = {pid: state.team for pid, state in sample.morning.players.items() if state.pre and state.team}
    return NextGames(
        season=season, days=days, lines=lines, priors=priors, ahead=sample.morning.ahead, cutoff=cutoff,
        teams=debut, ages=dict(ages or {}), out=out, played=played, ahead_played=ahead_played,
        ahead_points=ahead_points,
    )


def next_game_errors(sample: NextGames, coeffs: Coefficients, positions: Mapping[int, str],
                     grid: Sequence[float] = GRID_POSITION_LIFT) -> list[tuple[float, int, float, int]]:
    """For each lift on `grid`: the summed absolute error in next-game minutes and
    how many players it is over, first on teams with a regular sitting out, then
    on every team. Scored: players with five games for that team before the
    morning who played its next game."""
    out = []
    for lift in grid:
        morning = sample.morning(Positions(positions, lift))
        looks = outlooks(morning, coeffs, sample.out)
        short = short_n = every = every_n = 0.0
        for team, minutes in sample.played.items():
            missing_regular = any(m.player_id in sample.out for m in morning.rosters.get(team, ()))
            for pid, actual in minutes.items():
                state = morning.players.get(pid)
                if state is None or state.team != team or sum(state.current) < MIN_BEFORE:
                    continue
                look = looks.get(pid)
                if look is None or not look.missing:
                    continue
                minutes = minutes_for(role_of(state, coeffs), state, look.missing[0], coeffs, game=0) * (1.0 - look.short[0])
                error = abs(minutes - actual)
                every += error
                every_n += 1
                if missing_regular:
                    short += error
                    short_n += 1
        out.append((short, int(short_n), every, int(every_n)))
    return out


def fit_position_lift(
    errors: Sequence[Sequence[tuple[float, int, float, int]]], grid: Sequence[float] = GRID_POSITION_LIFT
) -> tuple[float, dict]:
    """The lift with the smallest next-game minutes error on teams missing a
    regular (`next_game_errors` of each morning), as the situation slope is
    picked, and the table it was picked from. Only the players around a missing
    regular move with it, so its error moves by hundredths of a minute: the
    fit's tolerance for ties, made for errors over every player, would keep it
    at the bottom of the grid whatever the seasons say."""
    short = [sum(e[i][0] for e in errors) for i in range(len(grid))]
    short_n = sum(e[0][1] for e in errors) if errors else 0
    every = [sum(e[i][2] for e in errors) for i in range(len(grid))]
    every_n = sum(e[0][3] for e in errors) if errors else 0
    if not short_n:
        return 0.0, {}
    maes = [v / short_n for v in short]
    table = {
        "players_scored": short_n,
        "minutes_mae_missing_a_regular": {str(g): round(v, 4) for g, v in zip(grid, maes)},
        "minutes_mae_every_team": {str(g): round(v / every_n, 4) for g, v in zip(grid, every)} if every_n else {},
    }
    return float(grid[maes.index(min(maes))]), table


# ---- near slope ------------------------------------------------------------------------------------

GRID_NEAR_SLOPE = (0.04, 0.06, 0.08, 0.10, 0.12, 0.14, 0.16)
GRID_NEAR_HALF_LIFE = (0.5, 1.0, 2.0, 3.0, 5.0)


def near_grid(coeffs: Coefficients) -> list[tuple[float, float]]:
    """(near slope, half-life) pairs to try: the season's slope everywhere first (no near slope),
    then every pair whose near slope differs from it."""
    out = [(coeffs.situation_slope, 0.0)]
    for near in GRID_NEAR_SLOPE:
        if near != coeffs.situation_slope:
            out += [(near, h) for h in GRID_NEAR_HALF_LIFE]
    return out


def ahead_game_errors(sample: NextGames, coeffs: Coefficients, positions: Mapping[int, str],
                      grid: Sequence[tuple[float, float]]) -> list[tuple[float, float, int, int]]:
    """For each (near slope, half-life) on `grid`: the summed absolute error in minutes over
    each team's next `NEAR_GAMES` games, the same for its next game alone, and how many player
    games each is over. Scored as `next_game_errors`: players with five games for that team
    before the morning, in the games they played. The outlook does not read the slope, so it is
    worked out once."""
    morning = sample.morning(Positions(positions, coeffs.position_lift))
    looks = outlooks(morning, coeffs, sample.out)
    # with no slope at all `role_of` leaves out what a slope is worked from, and every pair would
    # tie the season's: the roles are read with one in, which leaves the season's slope (0) as it is
    shaped = coeffs if (coeffs.situation_slope or coeffs.near_slope) else replace(coeffs, near_slope=1.0)
    rows: list[tuple[int, object, PlayerState, float, float, float]] = []   # game, role, state, missing, short, actual
    for team, games in sample.ahead_played.items():
        for game, minutes in enumerate(games):
            for pid, actual in minutes.items():
                state = morning.players.get(pid)
                if state is None or state.team != team or sum(state.current) < MIN_BEFORE:
                    continue
                look = looks.get(pid)
                if look is None or len(look.missing) <= game:
                    continue
                rows.append((game, role_of(state, shaped), state, look.missing[game], look.short[game], actual))
    out = []
    for near, half in grid:
        c = replace(coeffs, near_slope=near, near_half_life=half)
        every = first = 0.0
        every_n = first_n = 0
        for game, role, state, missing, short, actual in rows:
            error = abs(minutes_for(role, state, missing, c, game=game) * (1.0 - short) - actual)
            every += error
            every_n += 1
            if game == 0:
                first += error
                first_n += 1
        out.append((every, first, every_n, first_n))
    return out


def fit_near_slope(errors: Sequence[Sequence[tuple[float, float, int, int]]],
                   grid: Sequence[tuple[float, float]]) -> tuple[float, float, dict]:
    """The (near slope, half-life) with the smallest error over the next ten games
    (`ahead_game_errors` of each morning), and the table it was picked from. The first pair on
    `grid` is the season's slope everywhere, which wins ties."""
    every = [sum(e[i][0] for e in errors) for i in range(len(grid))]
    first = [sum(e[i][1] for e in errors) for i in range(len(grid))]
    every_n = sum(e[0][2] for e in errors) if errors else 0
    first_n = sum(e[0][3] for e in errors) if errors else 0
    if not every_n:
        return grid[0][0], grid[0][1], {}
    maes = [v / every_n for v in every]
    best = min(range(len(grid)), key=lambda i: (maes[i], i))
    near, half = grid[best]
    table = {
        "player_games_scored": every_n,
        "next_games_scored": first_n,
        "minutes_mae_next_ten": {f"{n}/{h}": round(v, 4) for (n, h), v in zip(grid, maes)},
        "minutes_mae_next_game": {f"{n}/{h}": round(v / first_n, 4) for (n, h), v in zip(grid, first)}
        if first_n else {},
    }
    return float(near), float(half), table


# ---- near weight of the projection -----------------------------------------------------------------

GRID_NEAR_PRIOR_GAMES = (0.0, 0.25, 0.5, 0.75, 1.0, 1.5, 2.0)
GRID_NEAR_PRIOR_HALF_LIFE = (1.0, 2.0, 3.0, 5.0, 8.0, 12.0)


def near_prior_grid(coeffs: Coefficients) -> list[tuple[float, float]]:
    """(near weight, half-life) pairs to try: the season's weight everywhere first (no near
    weight), then every pair whose near weight differs from it."""
    out = [(coeffs.minutes_prior_games, 0.0)]
    for near in GRID_NEAR_PRIOR_GAMES:
        if near != coeffs.minutes_prior_games:
            out += [(near, h) for h in GRID_NEAR_PRIOR_HALF_LIFE]
    return out


def ahead_prior_errors(sample: NextGames, coeffs: Coefficients, positions: Mapping[int, str],
                       grid: Sequence[tuple[float, float]]) -> list[tuple[float, float, int, int]]:
    """For each (near weight, half-life) on `grid`: the summed squared error in minutes over
    each team's next `NEAR_GAMES` games, the same for its next game alone, and how many player
    games each is over. Scored: every projected player with a game this season, in the games he
    played for the team he was on that morning. No floor of five games here: a player a few games
    into his season is the one the projection's weight moves most. The outlook does not read the
    weight, so it is worked out once."""
    morning = sample.morning(Positions(positions, coeffs.position_lift))
    looks = outlooks(morning, coeffs, sample.out)
    rows: list[tuple[int, object, PlayerState, float, float, float]] = []   # game, role, state, missing, short, actual
    for team, games in sample.ahead_played.items():
        for game, minutes in enumerate(games):
            for pid, actual in minutes.items():
                state = morning.players.get(pid)
                if state is None or state.team != team or state.prior is None or not state.n:
                    continue
                look = looks.get(pid)
                if look is None or len(look.missing) <= game:
                    continue
                rows.append((game, role_of(state, coeffs), state, look.missing[game], look.short[game], actual))
    out = []
    for near, half in grid:
        c = replace(coeffs, near_prior_games=near, near_prior_half_life=half)
        every = first = 0.0
        every_n = first_n = 0
        for game, role, state, missing, short, actual in rows:
            error = (minutes_for(role, state, missing, c, game=game) * (1.0 - short) - actual) ** 2
            every += error
            every_n += 1
            if game == 0:
                first += error
                first_n += 1
        out.append((every, first, every_n, first_n))
    return out


def published_minutes(state: PlayerState, look: Outlook, days: Sequence[date], coeffs: Coefficients) -> float:
    """The minutes a game of the line `project_player` publishes for the rest of the season:
    each remaining game's minutes, weighted by the chance he plays it."""
    role = role_of(state, coeffs)
    games = [minutes_for(role, state, missing, coeffs, game=i) * (1.0 - short)
             for i, (_day, _chance, missing, _usage, short)
             in enumerate(zip(days, look.chances, look.missing, look.missing_usage, look.short))]
    weights = look.chances if look.games > 0 else [1.0] * len(games)
    total = sum(weights)
    if games and total > 0:
        return sum(w * m for w, m in zip(weights, games)) / total
    return minutes_for(role, state, None, coeffs)


def season_prior_errors(sample: Sample, coeffs: Coefficients,
                        grid: Sequence[tuple[float, float]]) -> list[tuple[float, int]]:
    """For each (near weight, half-life) on `grid`: the summed absolute error of the published
    minutes a game (`published_minutes`) against what each player averaged over the rest of the
    season, and how many players it is over. The players are the fit's own (`records`), on a
    morning of the fit's days with its outlooks attached. For the error to be the published
    line's, the sample is built with the positions and the lift production prices with
    (`build_sample`'s `positions`), as `ahead_prior_errors` builds its mornings."""
    pool = records([sample])
    out = []
    for near, half in grid:
        c = replace(coeffs, near_prior_games=near, near_prior_half_life=half)
        total = 0.0
        for r in pool:
            days = sample.morning.ahead.get(r.state.team, [])
            total += abs(published_minutes(r.state, r.look, days, c) - r.after.minutes / r.after.games)
        out.append((total, len(pool)))
    return out


def fit_near_prior(errors: Sequence[Sequence[tuple[float, float, int, int]]],
                   season_errors: Sequence[Sequence[tuple[float, int]]],
                   grid: Sequence[tuple[float, float]]) -> tuple[float, float, dict]:
    """The (near weight, half-life) for the projection's weight on minutes, and the table it was
    picked from (`ahead_prior_errors` of each morning, `season_prior_errors` of each of the
    fit's). The first pair on `grid` is the season's weight everywhere, which wins ties.

    Only pairs whose rest-of-season error is within `TOLERANCE` of the first pair's are in the
    running. The rest of the season is the bound and not the score because it is what the
    season's weight was fitted on: by the fit's own measure of a tie a pair inside it prices the
    season as well, and a pair outside it trades the season's price for the next games'.

    Of those, the near weight is the one with the smallest error in the next game, the one game
    whose weight it is whatever the half-life. The half-life is then the one with the smallest
    error over the next ten games. One score for both would let a near weight stand in for a
    half-life the bound keeps out: over ten games no weight at all, growing back fast, scores
    like a small weight growing back slowly, and reads the next game worse.

    The season's weight everywhere stays in the running for that second pick. A near weight
    that reads the next game better and the next ten worse at every half-life left to it is
    not taken: a fade has to earn its place on both."""
    every = [sum(e[i][0] for e in errors) for i in range(len(grid))]
    first = [sum(e[i][1] for e in errors) for i in range(len(grid))]
    every_n = sum(e[0][2] for e in errors) if errors else 0
    first_n = sum(e[0][3] for e in errors) if errors else 0
    season = [sum(e[i][0] for e in season_errors) for i in range(len(grid))]
    season_n = sum(e[0][1] for e in season_errors) if season_errors else 0
    if not first_n or not season_n:
        return grid[0][0], grid[0][1], {}
    kept = [i for i in range(len(grid)) if season[i] <= season[0] * (1.0 + TOLERANCE)]
    near = grid[min(kept, key=lambda i: (first[i], i))][0]
    best = min((i for i in kept if i == 0 or grid[i][0] == near), key=lambda i: (every[i], i))
    names = [f"{n}/{h}" for n, h in grid]
    table = {
        "player_games_scored": every_n,
        "next_games_scored": first_n,
        "season_players_scored": season_n,
        "rest_of_season_tolerance": TOLERANCE,
        "minutes_rms_next_ten": {name: round((v / every_n) ** 0.5, 4) for name, v in zip(names, every)},
        "minutes_rms_next_game": {name: round((v / first_n) ** 0.5, 4) for name, v in zip(names, first)},
        "minutes_mae_rest_of_season": {name: round(v / season_n, 4) for name, v in zip(names, season)},
        "within_tolerance": [names[i] for i in kept],
    }
    return float(grid[best][0]), float(grid[best][1]), table


# ---- near rates ------------------------------------------------------------------------------------

GRID_NEAR_DEVELOPMENT = (0.0, 0.01, 0.02, 0.03, 0.04, 0.06)
# minutes of league play before its level counts half (a night of seven games is 3,360, a season
# about 590,000); the last is as good as no level at all
GRID_LEVEL_MINUTES = (0.0, 5_000.0, 10_000.0, 20_000.0, 50_000.0, 100_000.0, 1e9)
GRID_RATES_HALF_LIFE = (0.0, 3.0, 5.0, 7.0, 10.0, 14.0, 21.0, 28.0)     # days; 0: the season's rates everywhere


@dataclass(frozen=True)
class GamePlayed:
    """One player's game after a morning, as the model prices everything in it but his rates."""

    game: int                                   # which of his team's games after the morning (0: the next)
    day: date
    state: PlayerState
    minutes: float
    usage: float
    actual: float                               # his fantasy points in it

    def points(self, rates: Mapping[str, float]) -> tuple[float, float]:
        """His fantasy points in it at `rates`: from the stats a young player's growth lifts, and
        from his turnovers, which it does not."""
        line = {k: rates[k] * self.minutes * (self.usage if k in USAGE_LINE_KEYS else 1.0) for k in LINE_KEYS}
        lost = POINTS["tov"] * line["tov"]
        return fpts(line) - lost, lost


def games_played(sample: NextGames, coeffs: Coefficients, positions: Mapping[int, str],
                 games: int = NEAR_GAMES) -> tuple[Morning, list[GamePlayed]]:
    """The morning, and the first `games` games after it of every projected player with a game this
    season: the ones he played for the team he was on (`ahead_prior_errors`' players)."""
    morning = sample.morning(Positions(positions, coeffs.position_lift))
    looks = outlooks(morning, coeffs, sample.out)
    out: list[GamePlayed] = []
    for team, played in sample.ahead_points.items():
        days = morning.ahead.get(team, [])
        for game, points in enumerate(played[:games]):
            for pid, actual in points.items():
                state = morning.players.get(pid)
                if state is None or state.team != team or state.prior is None or not state.n:
                    continue
                look = looks.get(pid)
                if look is None or len(look.missing) <= game:
                    continue
                out.append(GamePlayed(
                    game=game, day=days[game], state=state, actual=actual,
                    minutes=minutes_for(role_of(state, coeffs), state, look.missing[game], coeffs, game=game)
                    * (1.0 - look.short[game]),
                    usage=usage_factor(state, look.missing_usage[game], coeffs),
                ))
    return morning, out


def next_game_rates_errors(sample: NextGames, coeffs: Coefficients,
                           positions: Mapping[int, str]) -> dict[str, tuple[int, list[list[float]]]]:
    """For each development bucket (and `older`, everyone past them): how many next games it is
    over, and the summed absolute error in fantasy points in them at each [league minutes of
    `GRID_LEVEL_MINUTES`][growth of `GRID_NEAR_DEVELOPMENT`], the near rates taken whole. `older`
    has no growth to try, so its one column is none."""
    morning, rows = games_played(sample, coeffs, positions, games=1)
    names = [name for name, _limit in DEVELOPING]
    count = {name: 0 for name in (*names, "older")}
    errors = {name: [[0.0] * (len(GRID_NEAR_DEVELOPMENT) if name in names else 1) for _ in GRID_LEVEL_MINUTES]
              for name in count}
    for i, minutes in enumerate(GRID_LEVEL_MINUTES):
        c = replace(coeffs, near_development={}, near_level_minutes=minutes, near_rates_half_life=1.0)
        level = league_level(morning, c)
        for row in rows:
            lifted, lost = row.points(rates_of(row.state, c, level=level))
            name = development_bucket(row.state.age) or "older"
            count[name] += i == 0
            for j, growth in enumerate(GRID_NEAR_DEVELOPMENT if name in names else (0.0,)):
                errors[name][i][j] += abs(lifted * (1.0 + growth) + lost - row.actual)
    return {name: (count[name], errors[name]) for name in count}


def fit_near_level(errors: Sequence[Mapping[str, tuple[int, list[list[float]]]]]) -> tuple[dict[str, float], float, dict]:
    """The growth of each bucket and the league minutes with the smallest error in the next game
    (`next_game_rates_errors` of each morning), and the table they were picked from. Each bucket's
    growth moves its own players alone, so at each number of league minutes the best is each
    bucket's own best."""
    names = list(errors[0]) if errors else []
    count = {name: sum(e[name][0] for e in errors) for name in names}
    if not sum(count.values()):
        return {}, 0.0, {}
    total = {name: [[sum(e[name][1][i][j] for e in errors) for j in range(len(errors[0][name][1][i]))]
                    for i in range(len(GRID_LEVEL_MINUTES))] for name in names}
    best = [sum(min(total[name][i]) for name in names) for i in range(len(GRID_LEVEL_MINUTES))]
    pick = best.index(min(best))
    every = sum(count.values())
    growth = {name: GRID_NEAR_DEVELOPMENT[total[name][pick].index(min(total[name][pick]))]
              for name in names if name != "older" and count[name]}
    return growth, GRID_LEVEL_MINUTES[pick], {
        "next_games_scored": every,
        "fpts_mae_next_game_by_level_minutes": {f"{m:g}": round(v / every, 4) for m, v in zip(GRID_LEVEL_MINUTES, best)},
        "fpts_mae_next_game_by_growth": {
            name: {"next_games": count[name],
                   **{str(g): round(v / count[name], 4) for g, v in zip(GRID_NEAR_DEVELOPMENT, total[name][pick])}}
            for name in growth
        },
    }


def ahead_rates_errors(sample: NextGames, coeffs: Coefficients, positions: Mapping[int, str],
                       grid: Sequence[float] = GRID_RATES_HALF_LIFE) -> list[tuple[float, float, int, int]]:
    """For each half-life on `grid`: the summed absolute error in fantasy points over each team's
    next `NEAR_GAMES` games, the same for its next game alone, and how many player games each is
    over. `coeffs` has the near rates' growth and league minutes."""
    morning, rows = games_played(sample, coeffs, positions)
    level = league_level(morning, replace(coeffs, near_rates_half_life=1.0))
    whole: dict[int, tuple[dict[str, float], dict[str, float]]] = {}
    for row in rows:
        if row.state.player_id not in whole:
            whole[row.state.player_id] = (rates_of(row.state, coeffs), rates_of(row.state, coeffs, level=level))
    out = []
    for half in grid:
        every = first = 0.0
        first_n = 0
        for row in rows:
            season, near = whole[row.state.player_id]
            share = level.share(row.day, half) if half else 0.0
            error = abs(sum(row.points({k: v + share * (near[k] - v) for k, v in season.items()})) - row.actual)
            every += error
            if row.game == 0:
                first += error
                first_n += 1
        out.append((every, first, len(rows), first_n))
    return out


def season_rates_errors(sample: Sample, coeffs: Coefficients,
                        grid: Sequence[float] = GRID_RATES_HALF_LIFE) -> list[tuple[float, int]]:
    """For each half-life on `grid`: the summed absolute error of the published line's fantasy
    points a game against what each player averaged over the rest of the season, and how many
    players it is over: `season_prior_errors`' players, on the same mornings built the same way."""
    pool = records([sample])
    out = []
    for half in grid:
        c = replace(coeffs, near_rates_half_life=half)
        level = league_level(sample.morning, c)
        total = 0.0
        for r in pool:
            live = project_player(r.state, r.look, sample.morning.ahead.get(r.state.team, []), c, r.generic, level=level)
            total += abs(fpts(live.per_game) - fpts(r.after.totals) / r.after.games)
        out.append((total, len(pool)))
    return out


def fit_rates_half_life(errors: Sequence[Sequence[tuple[float, float, int, int]]],
                        season_errors: Sequence[Sequence[tuple[float, int]]],
                        grid: Sequence[float] = GRID_RATES_HALF_LIFE) -> tuple[float, dict]:
    """The near rates' half-life in days, and the table it was picked from (`ahead_rates_errors`
    of each morning, `season_rates_errors` of each of the fit's). The first on `grid` is the
    season's rates everywhere (0), which wins ties.

    Step 7 takes the smallest error over the next ten games within the rest of the season's
    tolerance, where a slower fade buys the next games a percent. Here the last steps up the grid
    buy them a hundredth of one and cost the rest of the season several times that, so the two are
    weighed: each error as a share of the first's, the smallest sum of them, inside the same
    tolerance."""
    every = [sum(e[i][0] for e in errors) for i in range(len(grid))]
    first = [sum(e[i][1] for e in errors) for i in range(len(grid))]
    every_n = sum(e[0][2] for e in errors) if errors else 0
    first_n = sum(e[0][3] for e in errors) if errors else 0
    season = [sum(e[i][0] for e in season_errors) for i in range(len(grid))]
    season_n = sum(e[0][1] for e in season_errors) if season_errors else 0
    if not first_n or not season_n:
        return 0.0, {}
    kept = [i for i in range(len(grid)) if season[i] <= season[0] * (1.0 + TOLERANCE)]
    best = min(kept, key=lambda i: (every[i] / every[0] + season[i] / season[0], i))
    names = [f"{h:g}" for h in grid]
    return float(grid[best]), {
        "player_games_scored": every_n,
        "season_players_scored": season_n,
        "rest_of_season_tolerance": TOLERANCE,
        "fpts_mae_next_ten": {name: round(v / every_n, 4) for name, v in zip(names, every)},
        "fpts_mae_next_game": {name: round(v / first_n, 4) for name, v in zip(names, first)},
        "fpts_mae_rest_of_season": {name: round(v / season_n, 4) for name, v in zip(names, season)},
        "within_tolerance": [names[i] for i in kept],
    }
