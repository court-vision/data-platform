"""
Fitting how sure a chance to play may be (step 9 of the live projection's fit,
fits/live_projection_fit.py says the other eight).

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
from typing import Iterable, Mapping, Optional, Sequence

from cv_core.transformers.names import normalize_name
from fits.live_projection_model import (
    MAX_PLAY_CHANCE,
    PRE_DEBUT,
    REGULAR_MINUTES,
    WORDS,
    Coefficients,
    bucket,
    build_morning,
    play_chances,
    play_lean,
    play_share,
    role_of,
)
from services.live_projection_shapes import BoxLine, Prior, Word

AHEAD = 10                                  # his team's next games each player is scored on
START_DAYS, EVERY_DAYS = 14, 2              # mornings: every other game day from two weeks in
MIN_TEAM_GAMES = 5
ROLE_EDGES: tuple[float, ...] = (6.0, 9.0, 12.0, 15.0, 18.0)       # minutes a game; a knot between each two
HALF_LIVES: tuple[float, ...] = (1.0, 2.0, 3.0, 5.0)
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


def game_days(lines: Sequence[BoxLine]) -> list[date]:
    days = sorted({l.game_date for l in lines})
    return [d for d in days if d >= days[0] + timedelta(days=START_DAYS)][::EVERY_DAYS]


def next_games(
    season: int, days: Sequence[date], lines: Sequence[BoxLine], priors: Mapping[int, Prior], reports: Reports,
    coeffs: Coefficients,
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
        morning = build_morning(lines[:bisect_left(dates, day)], priors, {}, day)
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
            out.append(NextGames(season=season, streak=state.streak, minutes=role.base, lean=play_lean(state, coeffs),
                                 played=tuple(did), words=words))
    return out


def fit_role_shares(rows: Sequence[NextGames], coeffs: Coefficients) -> Coefficients:
    """`coeffs` with the shares: healthy players' next games played, over what the curve gave them."""
    curve = coeffs.plays[0]
    seen: list[list[float]] = [[0.0, 0.0, 0.0, 0.0] for _ in ROLE_EDGES]        # players, minutes, given, played
    for r in rows:
        k = bisect_left(ROLE_EDGES, r.minutes)
        if r.streak or k >= len(ROLE_EDGES):
            continue
        at = seen[k]
        at[0] += 1
        at[1] += r.minutes
        at[2] += sum(min(curve[j] * r.lean, MAX_PLAY_CHANCE) for j in range(1, len(r.played) + 1))
        at[3] += sum(r.played)
    fitted = [(round(m / n, 1), round(min(did / given, 1.0), 3)) for n, m, given, did in seen if n >= MIN_PLAYERS]
    return replace(coeffs, role_minutes=(*(m for m, _s in fitted), REGULAR_MINUTES), role_shares=(*(s for _m, s in fitted), 1.0))


def fit_words(rows: Sequence[NextGames], coeffs: Coefficients) -> Coefficients:
    """`coeffs` with the chances behind each word, for a regular, at the shares already in them."""
    sums = {name: [[0, 0.0, 0.0] for _ in range(PRE_DEBUT)] for name in WORDS}
    for r in rows:
        b, share = bucket(r.streak), play_share(r.minutes, coeffs)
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
        share = play_share(r.minutes, coeffs)
        for w in r.words:
            chances = play_chances(r.streak, False, _DAYS[:len(r.played)], r.lean, coeffs, word=w, share=share)
            for i, (chance, did) in enumerate(zip(chances, r.played)):
                (after if i else first).add(chance, did)
    return first, after


def fit_half_life(rows: Sequence[NextGames], coeffs: Coefficients) -> tuple[Coefficients, list[list[float]]]:
    """`coeffs` with the half-life that reads a missed player's later games best, and each one's error."""
    missed = [r for r in rows if r.streak]
    table = [[half, round(errors(missed, replace(coeffs, word_half_life=half))[1].record()["brier"], 4)]
             for half in HALF_LIVES]
    return replace(coeffs, word_half_life=min(table, key=lambda t: t[1])[0]), table


def carried_over(coeffs: Coefficients, committed: Coefficients) -> Coefficients:
    """`coeffs` with this step's numbers as `committed` has them."""
    return replace(coeffs, role_minutes=committed.role_minutes, role_shares=committed.role_shares,
                   available=committed.available, cleared=committed.cleared, carried=committed.carried, quiet=committed.quiet,
                   word_half_life=committed.word_half_life)


def without(coeffs: Coefficients) -> Coefficients:
    """The return curves alone: every player a regular, and no word heard."""
    return replace(coeffs, role_minutes=(), role_shares=(), available=(), cleared=(), carried=(), quiet=(), word_half_life=0.0)


def fit_chances(rows: Sequence[NextGames], coeffs: Coefficients) -> tuple[Coefficients, list[list[float]]]:
    """`coeffs` with everything of this step fitted on `rows`, and the half-lives tried."""
    return fit_half_life(rows, fit_words(rows, fit_role_shares(rows, without(coeffs))))


def hold_out(by_season: Mapping[int, Sequence[NextGames]], season: int, coeffs: Coefficients) -> dict:
    """`season` scored by a fit on the others, and by the curves alone."""
    fitted, _table = fit_chances([r for s, rows in by_season.items() if s != season for r in rows], coeffs)
    return {"season": season, "curve": errors(by_season[season], without(coeffs)), "fitted": errors(by_season[season], fitted)}


def combine(folds: Sequence[Mapping]) -> dict:
    """The folds of `hold_out` as one record."""
    return {
        name: {which: sum((f[which][i] for f in folds), Error()).record() for which in ("curve", "fitted")}
        for i, name in enumerate(("next_game", "games_after"))
    }
