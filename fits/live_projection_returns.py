"""
Fitting how much less a player plays in his first games back (step 10 of the
live projection's fit, fits/live_projection_fit.py says the others).

The minutes model reads a player's recent games and nothing about the hole in
them, so it hands a man back from three weeks out the minutes he had before. He
gets about a quarter fewer in his first game and nearly all of them by his
third. `return_ramp` takes them off. This fits its sizes, on minutes, with
everything else in the model held:

- **`return_one`, `return_long` and `return_half_life`:** the share of his
  minutes he is short of in his first game back, by the minutes he usually plays
  (`Role.usual`, at `MINUTES`) and by how many games he missed, from one to a
  long absence. Least squares over everyone who came back in his team's next
  game, on the morning of every game day, at each half-life of `HALF_LIVES`.
- **`return_fade`:** how much of that is left a game later, of `FADES`, over the
  next game of everyone who came back in one of his last `RECENT`.
- **`debut_short`:** the same share for a player who has not played this season,
  in his first game. How many games he missed adds nothing there: the minutes
  are a projection's, and he has not had them yet from this team this season.
- **`debut_fade`:** how much of that is left a game later, of `FADES`, over the
  next `AHEAD` games of the players still to play their first. Once they have,
  the model reads the minutes they got and there is nothing more to take off.

Why he was out was tried and left out: listed injured or not, the minutes he
usually plays and the games he missed already say it. So was giving him back,
in his recent minutes, what his earlier returns had cost him: that read the
next game worse.

All of it is squared error, because what a price needs is the minutes he plays
on average, and the smallest plain error would leave the short nights out.

The next game's absences are the ones that happened, as in steps 5 to 9. Which
of the games after it he comes back in is not known on a morning, so those are
read as the model prices them, off his chances.

`hold_out` refits on every season but one and scores that one, against no ramp.
"""

from __future__ import annotations

from bisect import bisect_left
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import date, timedelta
from typing import Iterable, Mapping, Optional, Sequence

from fits.live_projection_fit import TOLERANCE
from fits.live_projection_model import (
    BenchShare,
    Coefficients,
    PlayerState,
    Positions,
    Role,
    absence_bucket,
    build_morning,
    games_missed,
    minutes_for,
    once_back,
    outlooks,
    play_lean,
    return_ramp,
    role_of,
)
from fits.projection_fit import _least_squares
from services.live_projection_shapes import Availability, BoxLine, Prior

START_DAYS = 3                                  # the first morning, in days after opening night
AHEAD = 10                                      # each team's games a morning is read over
AHEAD_DAYS = tuple(range(14, 155, 7))           # the mornings the games ahead are read on, in days after opening night
RECENT = 5                                      # games since his return a player's next one still tells the fade by
MINUTES = (12.0, 20.0, 28.0)
HALF_LIVES = (2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0)     # games missed
FADES = tuple(i / 20 for i in range(20))
MAX_SHORT = 0.95


@dataclass(frozen=True)
class Return:
    """A player on a morning who is out or not long back, and what he played in his team's next games."""

    season: int
    state: PlayerState
    role: Optional[Role]
    missed: Optional[int]                       # `games_missed`: None once he is back
    again: float                                # `once_back`
    chances: tuple[float, ...]
    full: tuple[float, ...]                     # the minutes of each game with nothing taken off
    played: tuple[Optional[float], ...]         # and what he played in it; None: he did not

    @property
    def usual(self) -> float:
        return self.role.usual if self.role is not None else self.state.prior.minutes


def mornings(lines: Sequence[BoxLine]) -> list[tuple[date, int]]:
    """A season's mornings and how many games ahead each is read over: the next one on every game
    day, `AHEAD` of them on a morning a week."""
    days = sorted({l.game_date for l in lines})
    read = {day: 1 for day in days if day >= days[0] + timedelta(days=START_DAYS)}
    read.update({days[0] + timedelta(days=d): AHEAD for d in AHEAD_DAYS if days[0] + timedelta(days=d) <= days[-1]})
    return sorted(read.items())


def returns(
    season: int, read: Sequence[tuple[date, int]], lines: Sequence[BoxLine], priors: Mapping[int, Prior],
    ages: Mapping[int, float], sat_out: Mapping[int, str], coeffs: Coefficients, positions: Mapping[int, str],
) -> list[Return]:
    """Every projected player who is out on one of the mornings of `read` or came back in his last
    `RECENT` games, with the games of the ones ahead that he played for the team he was on. On a
    morning read one game ahead, the teams that play that day."""
    lines = sorted(lines, key=lambda l: (l.game_date, l.game_id, l.player_id))
    dates = [l.game_date for l in lines]
    schedule: dict[str, set[date]] = defaultdict(set)
    minutes: dict[tuple[str, date], dict[int, float]] = defaultdict(dict)
    debut: dict[int, tuple[date, str]] = {}
    for l in lines:
        schedule[l.team].add(l.game_date)
        minutes[(l.team, l.game_date)][l.player_id] = float(l.minutes)
        debut.setdefault(l.player_id, (l.game_date, l.team))
    out: list[Return] = []
    for day, games in read:
        teams = {pid: team for pid, (first, team) in debut.items() if first >= day}
        teams.update({pid: team for pid, team in sat_out.items() if pid not in debut})
        morning = build_morning(
            lines[:bisect_left(dates, day)], priors, {t: sorted(d for d in ds if d >= day) for t, ds in schedule.items()},
            day, teams={pid: team for pid, team in teams.items() if pid in priors}, ages=ages,
            positions=Positions(positions, coeffs.position_lift),
        )
        absent = {
            m.player_id: Availability(out_next=True)
            for team, members in morning.rosters.items() if morning.ahead.get(team)
            for m in members if m.player_id not in minutes[(team, morning.ahead[team][0])]
        }
        looks = outlooks(morning, coeffs, absent)
        for pid, state in morning.players.items():
            days = morning.ahead.get(state.team or "", [])[:games]
            look = looks.get(pid)
            if state.prior is None or look is None or not days or (games == 1 and days[0] != day):
                continue
            missed = games_missed(state.streak, state.pre, absent.get(pid))
            if missed is None and not (state.gap and state.back <= RECENT):
                continue
            played = tuple(minutes[(state.team, d)].get(pid) for d in days)
            if all(m is None for m in played):
                continue
            role = role_of(state, coeffs)
            out.append(Return(
                season=season, state=state, role=role, missed=missed,
                again=once_back(absence_bucket(state.streak, state.pre, absent.get(pid)), play_lean(state, coeffs),
                                coeffs, BenchShare.of(role.base if role is not None else None,
                                                      role.near.base if role is not None and role.near is not None else None,
                                                      coeffs).at(0)),
                chances=tuple(look.chances[:len(days)]), played=played,
                full=tuple(minutes_for(role, state, look.missing[i], coeffs, game=i) for i in range(len(days))),
            ))
    return out


@dataclass
class Error:
    """What a player's games were priced at, in minutes, against what he played."""

    n: int = 0
    squared: float = 0.0
    absolute: float = 0.0
    gap: float = 0.0                            # priced less played

    def add(self, priced: float, played: float) -> None:
        self.n += 1
        self.squared += (priced - played) ** 2
        self.absolute += abs(priced - played)
        self.gap += priced - played

    def __add__(self, other: "Error") -> "Error":
        return Error(self.n + other.n, self.squared + other.squared, self.absolute + other.absolute, self.gap + other.gap)

    def record(self) -> dict:
        n = max(self.n, 1)
        return {"games": self.n, "rms": round((self.squared / n) ** 0.5, 4), "mae": round(self.absolute / n, 4),
                "too_high": round(self.gap / n, 3)}


def without(coeffs: Coefficients) -> Coefficients:
    """`coeffs` with nothing taken off for a player coming back."""
    return replace(coeffs, return_minutes=(), return_one=(), return_long=(), return_half_life=0.0, return_fade=0.0,
                   debut_short=(), debut_fade=0.0)


def _at(minutes: float) -> list[float]:
    """How much each point of `MINUTES` counts for a player who usually plays `minutes` (the model's
    straight lines between them)."""
    if minutes <= MINUTES[0]:
        return [1.0, *(0.0 for _ in MINUTES[1:])]
    for i in range(1, len(MINUTES)):
        if minutes < MINUTES[i]:
            along = (minutes - MINUTES[i - 1]) / (MINUTES[i] - MINUTES[i - 1])
            return [1.0 - along if j == i - 1 else along if j == i else 0.0 for j in range(len(MINUTES))]
    return [*(0.0 for _ in MINUTES[1:]), 1.0]


def _shares(rows: Sequence[Return], weights: Sequence[Sequence[float]]) -> tuple[tuple[float, ...], float]:
    """The share of his next game's minutes each weight stands for that leaves the least squared
    error over `rows`, and that error."""
    X = [[r.full[0] * w for w in by] for r, by in zip(rows, weights)]
    y = [r.full[0] - r.played[0] for r in rows]
    shares = tuple(round(min(max(b, 0.0), MAX_SHORT), 3) for b in _least_squares(X, y))
    return shares, sum((t - sum(b * v for b, v in zip(shares, x))) ** 2 for x, t in zip(X, y))


def fit_first_game(rows: Sequence[Return], coeffs: Coefficients) -> tuple[Coefficients, dict]:
    """`coeffs` with what a player is short of in his first game back and in a season's first, and
    the half-lives tried. The fades are still 0."""
    back = [r for r in rows if r.played[0] is not None and r.missed and not r.state.pre]
    debut = [r for r in rows if r.played[0] is not None and r.missed and r.state.pre]
    if not back or not debut:
        return without(coeffs), {}
    at = [_at(r.usual) for r in back]
    tried: dict[float, tuple[tuple[float, ...], float]] = {}
    for half in HALF_LIVES:
        one = [0.5 ** ((r.missed - 1) / half) for r in back]
        tried[half] = _shares(back, [[*(a * o for a in by), *(a * (1.0 - o) for a in by)] for by, o in zip(at, one)])
    half = min(HALF_LIVES, key=lambda h: tried[h][1])
    shares, n = tried[half][0], len(MINUTES)
    return replace(
        coeffs, return_minutes=MINUTES, return_one=shares[:n], return_long=shares[n:], return_half_life=half,
        return_fade=0.0, debut_short=_shares(debut, [_at(r.usual) for r in debut])[0], debut_fade=0.0,
    ), {f"{h:g}": round((error / len(back)) ** 0.5, 4) for h, (_shares_, error) in tried.items()}


def errors(rows: Iterable[Return], coeffs: Coefficients) -> Error:
    """How far the minutes of `rows`' games are from the ones played."""
    out = Error()
    for r in rows:
        short = return_ramp(r.state, r.role, r.chances, r.missed, r.again, coeffs)
        for full, off, played in zip(r.full, short, r.played):
            if played is not None:
                out.add(full * (1.0 - off), played)
    return out


def next_game(rows: Iterable[Return]) -> list[Return]:
    """`rows` with only the next game of each, those who played it."""
    return [replace(r, chances=r.chances[:1], full=r.full[:1], played=r.played[:1]) for r in rows if r.played[0] is not None]


def groups(rows: Sequence[Return]) -> dict[str, list[Return]]:
    """The games each part of the ramp is fitted and scored on."""
    near, ahead = next_game(rows), [r for r in rows if len(r.full) > 1]
    return {
        "first_game_back": [r for r in near if r.missed is not None and not r.state.pre],
        "first_of_the_season": [r for r in near if r.state.pre],
        "just_back": [r for r in near if r.missed is None],
        "next_ten_out": [r for r in ahead if r.missed is not None and not r.state.pre],
        "next_ten_before_the_first": [r for r in ahead if r.state.pre],
        "next_ten_just_back": [r for r in ahead if r.missed is None],
    }


def fit_returns(rows: Sequence[Return], coeffs: Coefficients) -> tuple[Coefficients, dict]:
    """`coeffs` with everything of this step fitted on `rows`, and what was tried."""
    fitted, halves = fit_first_game(rows, coeffs)
    if not halves:
        return fitted, {}
    by = groups(rows)
    tried = {"rms_first_game_back_by_half_life": halves}
    for name, group in (("return_fade", "just_back"), ("debut_fade", "next_ten_before_the_first")):
        table = {fade: errors(by[group], replace(fitted, **{name: fade})) for fade in FADES}
        fitted = replace(fitted, **{name: min(FADES, key=lambda fade: table[fade].squared)})
        tried[f"rms_{group}_by_{name}"] = {f"{fade:g}": e.record()["rms"] for fade, e in table.items()}
    return fitted, tried


def hold_out(by_season: Mapping[int, Sequence[Return]], season: int, coeffs: Coefficients) -> dict:
    """`season` scored by a fit on the others, and with nothing taken off."""
    fitted, _tried = fit_returns([r for s, rows in by_season.items() if s != season for r in rows], coeffs)
    return {name: {"none": errors(rows, without(coeffs)), "ramp": errors(rows, fitted)}
            for name, rows in groups(by_season[season]).items()}


def combine(folds: Sequence[Mapping]) -> dict:
    """The folds of `hold_out` as one record."""
    return {name: {which: sum((f[name][which] for f in folds), Error()).record() for which in ("none", "ramp")}
            for name in (folds[0] if folds else ())}


def keeps(none: float, ramp: float, scored: int) -> bool:
    """Whether the ramp stays: its rest-of-season error over `scored` players is no worse than taking
    nothing off, within the fit's tolerance. With no one scored it was never put to the test."""
    return scored > 0 and ramp <= none * (1.0 + TOLERANCE)
