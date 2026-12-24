"""
Fitting how sure a chance to play may be (step 9 of the live projection's fit,
fits/live_projection_fit.py says the others).

The return curves (step 1) are fitted on regulars, on box scores alone. Two
things they cannot know decide most of whether a player plays his team's next
game:

- **How far down the bench he is.** A healthy player who gets eight minutes a
  night sits about a third of his team's games, and nothing announces it.
  `role_shares` is what the players who played their team's last game went on to
  play of its next ten, over what the curve gave them, by the minutes they had
  been playing (`Role.base`). A regular's is 1 by construction, and the share
  hardly moves from the next game to the fortieth, so one number does for all.
- **What the injury reports have and have not said** (`Word`). A player the
  report for his team's next game puts in doubt is not fitted here: his status
  has its own chance (services/status_refit.py). For the others, by how many
  games in a row they have just missed, the share who played the next one, over
  their `role_shares`: `available` (the report names him so), `cleared` (his team
  filed and left him off, after an absence the reports had listed or none at
  all), `carried` (he was listed for the last game and his team has not filed for
  the next) and `quiet` (he missed the last game and no report ever said why).

The games after the next follow it part of the way (`play_chances`):
`word_half_life` is the one, of `HALF_LIVES`, with the smallest error over a
missed player's next games.

A third shows on the second night of a back-to-back (`fit_second_nights`), when
regulars are rested and the bench plays for them. `second_shares` is what the
players who played their team's last game went on to play of the second nights
among its next ten, over what everything above gave them, by minutes.
`second_age` and `second_out` are how much lower it is for a regular ten years
older and for one who is still out, by least squares. `second_own` is how many
of his own second nights it takes to count as much as all that, the one of
`OWN_NIGHTS` with the smallest error. Only games whose chance no word gives
count: once his team has filed, it has said whether he rests, and the words'
chances are fitted on second nights too. The first night of a back-to-back
needs nothing: regulars play it as they play any other.

**The reports** are the NBA's own injury reports of past seasons, the one of
half past five in the afternoon, as CSVs (`Reports.read`). Each game day is read
twice, off the report of the evening before and off the one of the day: a
morning's build and the afternoon's reprices stand between the two. They name
players by name, matched to the players who have a line that season.

Whether a player with no line and no word is still on the team is not in either
source, so a player counts until the last day he has a line for the team or a
place on its report.

`hold_out` refits on every season but one and scores that one, against the
curves alone.
"""

from __future__ import annotations

import csv
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable, Iterator, Mapping, Optional, Sequence

from cv_core.transformers.names import normalize_name
from fits.live_projection_model import (
    MAX_PLAY_CHANCE,
    PRE_DEBUT,
    REGULAR_MINUTES,
    SECOND_NIGHT_AGE,
    WORDS,
    BenchShare,
    Coefficients,
    bucket,
    build_morning,
    play_chances,
    play_lean,
    role_of,
    second_night_share,
    second_nights,
    word_chance,
)
from services.live_projection_shapes import BoxLine, Prior, Word

AHEAD = 10                                  # his team's next games each player is scored on
START_DAYS, EVERY_DAYS = 14, 2              # mornings: every other game day from two weeks in
MIN_TEAM_GAMES = 5
ROLE_EDGES: tuple[float, ...] = (6.0, 9.0, 12.0, 15.0, 18.0)       # minutes a game; a knot between each two
HALF_LIVES: tuple[float, ...] = (1.0, 2.0, 3.0, 5.0)
NIGHT_EDGES: tuple[float, ...] = (8.0, 14.0, 20.0, 26.0, 32.0)     # minutes a game; a second night's knots, the same way
OWN_NIGHTS: tuple[float, ...] = (4.0, 6.0, 8.0, 10.0, 13.0, 17.0, 25.0)
LISTED = ("out", "doubtful", "questionable")    # a place on the last game's report that explains an absence
MIN_PLAYERS = 30                            # a share measured on fewer is the bucket's before it


@dataclass
class Reports:
    """A season's injury reports, by the day each was put out and the game it is about."""

    status: dict[tuple[date, date, int], str] = field(default_factory=dict)     # (report, game, player)
    unfiled: set[tuple[date, date, str]] = field(default_factory=set)           # (report, game, team)
    covers: set[tuple[date, date]] = field(default_factory=set)                 # (report, game) at all
    listed: dict[tuple[int, str], date] = field(default_factory=dict)           # (player, team) -> last named

    @classmethod
    def read(cls, path: Path, names: Mapping[int, str], playing: Iterable[int]) -> "Reports":
        """A `reports_<season>.csv`: report_day, game_date, team, submitted ("0": not filed yet), name,
        status. `playing` is who has a line that season: a name shared by two players is his."""
        ids: dict[str, list[int]] = defaultdict(list)
        for pid in sorted(set(playing)):
            if pid in names:
                ids[normalize_name(names[pid])].append(pid)
        out = cls()
        with open(path) as f:
            for r in csv.DictReader(f):
                at = (date.fromisoformat(r["report_day"]), date.fromisoformat(r["game_date"][:10]))
                out.covers.add(at)
                if r["submitted"] == "0":
                    out.unfiled.add((*at, r["team"]))
                    continue
                pid = next(iter(ids.get(normalize_name(r["name"] or ""), ())), None)
                if pid is None:
                    continue
                out.status[(*at, pid)] = r["status"]
                have = out.listed.get((pid, r["team"]))
                out.listed[(pid, r["team"])] = max(have, at[1]) if have else at[1]
        return out

    def word(self, report: date, game: date, last: Optional[date], pid: int, team: str) -> Optional[Word]:
        """What `report` says of him for `game`: None when it puts him in doubt or does not cover the game."""
        status = self.status.get((report, game, pid))
        if (report, game) not in self.covers or status not in (None, "available"):
            return None
        was_out = last is not None and self.status.get((last, last, pid)) in LISTED
        return Word(was_out=was_out, filed=(report, game, team) not in self.unfiled, available=status == "available")


@dataclass(frozen=True)
class NextGames:
    """A player on the morning of one of his team's game days, and which of its next games he played."""

    season: int
    streak: int
    minutes: float
    lean: float
    played: tuple[bool, ...]
    words: tuple[Word, ...]                     # the evening before's and the day's, where they put him in no doubt
    second: tuple[bool, ...] = ()               # which of those games are the second night of a back-to-back
    age: Optional[float] = None
    nights: tuple[int, int] = (0, 0)            # `PlayerState.nights`
    near: Optional[float] = None                # his minutes at the near memory (`Role.near`)

    def share(self, coeffs: Coefficients) -> BenchShare:
        return BenchShare.of(self.minutes, self.near, coeffs)

    def minutes_at(self, game: int, coeffs: Coefficients) -> float:
        """The minutes his share is read at in his team's `game`-th next game (0: the next)."""
        if self.near is None:
            return self.minutes
        return self.minutes + (self.near - self.minutes) * 0.5 ** (game / coeffs.near_memory_half_life)


def game_days(lines: Sequence[BoxLine]) -> list[date]:
    days = sorted({l.game_date for l in lines})
    return [d for d in days if d >= days[0] + timedelta(days=START_DAYS)][::EVERY_DAYS]


def next_games(
    season: int, days: Sequence[date], lines: Sequence[BoxLine], priors: Mapping[int, Prior], reports: Reports,
    coeffs: Coefficients, ages: Optional[Mapping[int, float]] = None,
) -> list[NextGames]:
    """Every player on a team that plays on one of `days`, as he stood that morning."""
    lines = sorted(lines, key=lambda l: (l.game_date, l.game_id, l.player_id))
    dates = [l.game_date for l in lines]
    by_team: dict[str, set[date]] = defaultdict(set)
    on: dict[int, list[date]] = defaultdict(list)
    last_line: dict[tuple[int, str], date] = {}
    for l in lines:
        by_team[l.team].add(l.game_date)
        on[l.player_id].append(l.game_date)
        last_line[(l.player_id, l.team)] = l.game_date
    schedule = {team: sorted(ds) for team, ds in by_team.items()}
    out: list[NextGames] = []
    for day in days:
        morning = build_morning(lines[:bisect_left(dates, day)], priors, {}, day, ages=ages)
        for pid, state in morning.players.items():
            played = schedule.get(state.team or "", [])
            i = bisect_left(played, day)
            if state.n == 0 or i >= len(played) or played[i] != day or state.team_played < MIN_TEAM_GAMES:
                continue
            here = (pid, state.team)
            if max(last_line.get(here, day - timedelta(days=1)), reports.listed.get(here, date.min)) < day:
                continue                        # nothing says he was still on the team
            last = played[i - 1] if i else None
            words = tuple(w for w in (reports.word(r, day, last, pid, state.team) for r in (day - timedelta(days=1), day))
                          if w is not None)
            if not words:
                continue
            # one game of his a slot between his team's games: a traded player's others fill none twice
            did, before = [], bisect_left(on[pid], day)
            for d in played[i:i + AHEAD]:
                upto = bisect_right(on[pid], d)
                did.append(upto > before)
                before = upto
            role = role_of(state, coeffs)
            out.append(NextGames(season=season, streak=state.streak, minutes=role.base,
                                 near=role.near.base if role.near is not None else None, lean=play_lean(state, coeffs),
                                 played=tuple(did), words=words, age=state.age, nights=state.nights,
                                 second=tuple(second_nights(played[i:i + AHEAD], last))))
    return out


def fit_role_shares(rows: Sequence[NextGames], coeffs: Coefficients) -> Coefficients:
    """`coeffs` with the shares: healthy players' next games played, over what the curve gave them. A
    game counts at his minutes as that game reads them, which the near memory moves (`NextGames.minutes_at`).
    The model blends the shares at the two minutes instead (`BenchShare`), and the difference is small: over
    five seasons, players whose minutes had moved by five or more were given 72.3% and played 72.5%."""
    curve = coeffs.plays[0]
    seen: list[list[float]] = [[0.0, 0.0, 0.0, 0.0] for _ in ROLE_EDGES]        # players, minutes, given, played
    for r in rows:
        if r.streak:
            continue
        for j, did in enumerate(r.played):
            minutes = r.minutes_at(j, coeffs)
            k = bisect_left(ROLE_EDGES, minutes)
            if k >= len(ROLE_EDGES):
                continue
            at = seen[k]
            at[0] += 1 / len(r.played)
            at[1] += minutes / len(r.played)
            at[2] += min(curve[j + 1] * r.lean, MAX_PLAY_CHANCE)
            at[3] += did
    fitted = [(round(m / n, 1), round(min(did / given, 1.0), 3)) for n, m, given, did in seen if n >= MIN_PLAYERS]
    return replace(coeffs, role_minutes=(*(m for m, _s in fitted), REGULAR_MINUTES), role_shares=(*(s for _m, s in fitted), 1.0))


def fit_words(rows: Sequence[NextGames], coeffs: Coefficients) -> Coefficients:
    """`coeffs` with the chances behind each word, for a regular, at the shares already in them."""
    sums = {name: [[0, 0.0, 0.0] for _ in range(PRE_DEBUT)] for name in WORDS}
    for r in rows:
        b, share = bucket(r.streak), r.share(coeffs).at(0)
        for w in r.words:
            if w.available:
                name = "available"
            elif b and not w.was_out:
                name = "quiet"
            elif w.filed:
                name = "cleared"
            elif b:
                name = "carried"
            else:
                continue                        # healthy, and nothing said yet: the curve's
            at = sums[name][b]
            at[0] += 1
            at[1] += share
            at[2] += r.played[0]
    out: dict[str, tuple[Optional[float], ...]] = {}
    for name, by in sums.items():
        chances: list[Optional[float]] = []
        for n, given, did in by:
            chances.append(round(min(did / given, 1.0), 3) if n >= MIN_PLAYERS else (chances[-1] if chances else None))
        out[name] = tuple(chances)
    return replace(coeffs, **out)


@dataclass
class Error:
    """Squared error of a set of chances, and what they said against what happened."""

    n: int = 0
    squared: float = 0.0
    said: float = 0.0
    played: float = 0.0

    def add(self, chance: float, did: bool) -> None:
        self.n += 1
        self.squared += (chance - did) ** 2
        self.said += chance
        self.played += did

    def __add__(self, other: "Error") -> "Error":
        return Error(self.n + other.n, self.squared + other.squared, self.said + other.said, self.played + other.played)

    def record(self) -> dict:
        n = max(self.n, 1)
        return {"games": self.n, "brier": round(self.squared / n, 4), "said": round(self.said / n, 4),
                "played": round(self.played / n, 4)}


# play_chances reads its games off dates; with no status and no return date only their number counts
_DAYS = tuple(date(2000, 1, 1) + timedelta(days=i) for i in range(AHEAD))


def errors(rows: Iterable[NextGames], coeffs: Coefficients) -> tuple[Error, Error]:
    """How far the chances sit from what happened: over each player's next game, and over the games after it."""
    first, after = Error(), Error()
    for r in rows:
        share = r.share(coeffs)
        night = second_night_share(r.minutes, r.lean, r.age, r.streak > 0, r.nights, coeffs)
        for w in r.words:
            chances = play_chances(r.streak, False, _DAYS[:len(r.played)], r.lean, coeffs, word=w, share=share,
                                   second=r.second, night=night)
            for i, (chance, did) in enumerate(zip(chances, r.played)):
                (after if i else first).add(chance, did)
    return first, after


def fit_half_life(rows: Sequence[NextGames], coeffs: Coefficients) -> tuple[Coefficients, list[list[float]]]:
    """`coeffs` with the half-life that reads a missed player's later games best, and each one's error."""
    missed = [r for r in rows if r.streak]
    table = [[half, round(errors(missed, replace(coeffs, word_half_life=half))[1].record()["brier"], 4)]
             for half in HALF_LIVES]
    return replace(coeffs, word_half_life=min(table, key=lambda t: t[1])[0]), table


def _second_games(rows: Iterable[NextGames], coeffs: Coefficients) -> Iterator[tuple[NextGames, float, bool]]:
    """Each second night among the players' next games whose chance no word gives (`word_chance`): whose
    it is, the chance he has on any other night, and whether he played."""
    for r in rows:
        if True not in r.second:
            continue
        share = r.share(coeffs)
        for w in r.words:
            said = word_chance(bucket(r.streak), w, coeffs) is not None
            chances = play_chances(r.streak, False, _DAYS[:len(r.played)], r.lean, coeffs, word=w, share=share)
            for i, (chance, did, second) in enumerate(zip(chances, r.played, r.second)):
                if second and not (said and i == 0):
                    yield r, chance, did


def fit_second_nights(rows: Sequence[NextGames], coeffs: Coefficients) -> tuple[Coefficients, list[list[float]]]:
    """`coeffs` with a second night's share, at the other numbers already in them, and each weight of his
    own nights with its error."""
    games = [(r, chance, did) for r, chance, did in _second_games(rows, coeffs) if chance > 0.0]
    seen = [[0.0, 0.0, 0.0, 0.0] for _ in range(len(NIGHT_EDGES) + 1)]     # games, minutes, given, played
    for r, chance, did in games:
        if r.streak:
            continue
        at = seen[bisect_right(NIGHT_EDGES, r.minutes)]
        at[0] += 1
        at[1] += r.minutes
        at[2] += chance
        at[3] += did
    knots = [(round(m / n, 1), round(played / given, 3)) for n, m, given, played in seen if n >= MIN_PLAYERS and played]
    if not knots:
        return coeffs, []
    level = replace(coeffs, second_minutes=tuple(m for m, _s in knots), second_shares=tuple(s for _m, s in knots),
                    second_age=0.0, second_out=0.0, second_own=1.0)

    # what is left over against age and against being out, together (two unknowns, least squares)
    aa = ao = oo = ay = oy = 0.0
    for r, chance, did in games:
        regular = min(r.minutes / REGULAR_MINUTES, 1.0) * chance
        a = regular * (r.age - SECOND_NIGHT_AGE) / 10.0 if r.age is not None else 0.0
        o = regular if r.streak else 0.0
        over = chance * second_night_share(r.minutes, r.lean, None, False, (0, 0), level) - did
        aa, ao, oo, ay, oy = aa + a * a, ao + a * o, oo + o * o, ay + a * over, oy + o * over
    det = aa * oo - ao * ao
    if det > 0.0:
        level = replace(level, second_age=round((ay * oo - oy * ao) / det, 3), second_out=round((oy * aa - ay * ao) / det, 3))

    table = []
    for own in OWN_NIGHTS:
        tried = replace(level, second_own=own)
        squared = sum((min(chance * second_night_share(r.minutes, r.lean, r.age, r.streak > 0, r.nights, tried),
                           MAX_PLAY_CHANCE) - did) ** 2 for r, chance, did in games)
        table.append([own, round(squared / len(games), 5)])
    return replace(level, second_own=min(table, key=lambda t: t[1])[0]), table


def carried_over(coeffs: Coefficients, committed: Coefficients) -> Coefficients:
    """`coeffs` with this step's numbers as `committed` has them."""
    return replace(coeffs, role_minutes=committed.role_minutes, role_shares=committed.role_shares,
                   available=committed.available, cleared=committed.cleared, carried=committed.carried, quiet=committed.quiet,
                   word_half_life=committed.word_half_life, second_minutes=committed.second_minutes,
                   second_shares=committed.second_shares, second_age=committed.second_age, second_out=committed.second_out,
                   second_own=committed.second_own)


def without(coeffs: Coefficients) -> Coefficients:
    """The return curves alone: every player a regular, every night the same, and no word heard."""
    return replace(coeffs, role_minutes=(), role_shares=(), available=(), cleared=(), carried=(), quiet=(), word_half_life=0.0,
                   second_minutes=(), second_shares=(), second_age=0.0, second_out=0.0, second_own=0.0)


def fit_chances(rows: Sequence[NextGames], coeffs: Coefficients) -> tuple[Coefficients, dict]:
    """`coeffs` with everything of this step fitted on `rows`, and what was tried for the two numbers
    picked off a list."""
    fitted, half_lives = fit_half_life(rows, fit_words(rows, fit_role_shares(rows, without(coeffs))))
    fitted, own_nights = fit_second_nights(rows, fitted)
    return fitted, {"half_lives": half_lives, "own_nights": own_nights}


def second_night_errors(rows: Iterable[NextGames], coeffs: Coefficients) -> tuple[Error, Error]:
    """The chances on second nights whose chance no word gives, read as any other night and as second nights."""
    same, second = Error(), Error()
    for r, chance, did in _second_games(rows, coeffs):
        night = second_night_share(r.minutes, r.lean, r.age, r.streak > 0, r.nights, coeffs)
        same.add(chance, did)
        second.add(min(chance * night, MAX_PLAY_CHANCE), did)
    return same, second


def hold_out(by_season: Mapping[int, Sequence[NextGames]], season: int, coeffs: Coefficients) -> dict:
    """`season` scored by a fit on the others, and by the curves alone. Its regulars' second nights once more,
    by that fit and by the same one with every night alike."""
    fitted, _tried = fit_chances([r for s, rows in by_season.items() if s != season for r in rows], coeffs)
    rows = by_season[season]
    return {"season": season, "curve": errors(rows, without(coeffs)), "fitted": errors(rows, fitted),
            "second_nights": second_night_errors([r for r in rows if r.minutes >= REGULAR_MINUTES], fitted)}


def combine(folds: Sequence[Mapping]) -> dict:
    """The folds of `hold_out` as one record."""
    return {
        **{name: {which: sum((f[which][i] for f in folds), Error()).record() for which in ("curve", "fitted")}
           for i, name in enumerate(("next_game", "games_after"))},
        "regulars_second_nights": {which: sum((f["second_nights"][i] for f in folds), Error()).record()
                                   for i, which in enumerate(("as_any_night", "fitted"))},
    }
