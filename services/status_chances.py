"""
Chance by status: how often a player given each injury status went on to play.

Every price caps a player's chance of his next game by his verdict, from a
table set by hand (`cv_core.availability.NEXT_GAME_CHANCE`: out 0, doubtful
0.05, questionable 0.15, day-to-day 0.5, probable 0.9). Pricing engine step 8
fits those chances from our own verdicts and box scores instead. This is its
first half (8a), in shadow: it fits them and checks them on held-out dates, and
nothing but the dashboard reads the result. No price changes.

Each (player, game date) with a report and a game is read twice, by replaying
the resolver over the report log the way the scorecard does
(services/availability_scorecard.py):

    morning   his verdict at 10 AM ET on the game date (at the tip when it is
              earlier): what pickups, streams and most lineups are set on
    tip       his verdict at the tip: what the last lineup lock saw

and graded by whether he played (a line in nba.player_game_stats for the game).
A player named only by the box score's list at the tip is left out, as the
scorecard leaves him out, so both reads grade the same players. His team on a
date comes from his own lines around it, so a player traded since keeps his
old team's games.
A date counts only when both ESPN sources were read before its first tip (the
scorecard's covered dates) and its games' lines are in.

A status means more for a regular than for a player at the end of the bench: a
questionable starter mostly plays, a questionable two-way player mostly is not
in the box score at all. So each sample is also split by role: a regular has
played at least `ROLE_GAMES` games in the `ROLE_DAYS` days before the date,
averaging at least `ROLE_MINUTES` minutes in them; everyone else is "others".

The fitted chance of a status (for everyone, for regulars, for others) is the
share who played, pulled toward the fixed table by `PRIOR` samples, so a status
seen a handful of times stays close to it: (played + PRIOR * fixed) / (players + PRIOR).

The held-out check: fit on the earlier two thirds of the dates, then score on
the later third, by Brier score (the mean squared gap between the chance and
what happened: 0 is perfect, 0.25 is a coin flip), three tables: the fixed one,
one fitted by status, and one fitted by status and role. Only the capped
statuses are scored. The gate (step 8, "fitted chances beat the fixed table on
held-out games") is met when the table fitted by status and role scores lower
than the fixed one at both reads.

The fixed table is cautious on purpose (a start spent on a player who sits is
the costly mistake), so it is not trying to be an honest chance. Step 8b
(services/status_refit.py) refits honest chances every morning from the
morning read, and the projection and the engine read them; any caution is left
to the callers.

Blocking DB: call `build_status_chances` through `run_in_db_thread`.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Iterable, Mapping, Optional, Sequence

from cv_core.availability import NEXT_GAME_CHANCE
from cv_core.nba_calendar import nba_date_et
from db.base import db
from pipelines.availability import Slate, _stored_report
from pipelines.transformers.availability import ET, VERDICTS, Report, resolve
from schemas.status_chances import (
    StatusChance,
    StatusChanceCheck,
    StatusChanceRead,
    StatusChances,
    StatusGroup,
)
from services.availability_scorecard import (
    BOX,
    CLAIM,
    PLAYED_SQL,
    REPORTS_SQL,
    WATCHED,
    _players,
    _slates,
    game_context,
)

MAX_DAYS = 120
# A regular: `ROLE_GAMES` or more games in the `ROLE_DAYS` days before, at `ROLE_MINUTES` or more a game
ROLE_DAYS = 60
ROLE_GAMES = 3
ROLE_MINUTES = 15.0
PRIOR = 4.0
MORNING = time(10, 0)
FIT_SHARE = 2 / 3
READS = ("morning", "tip")
# Fantasy games only: a traded player's team and the role split come from them. The role counts
# only the lines the live projection reads to price him (regular season, with a team), so a
# status is fitted and priced for the same role.
MINUTES_SQL = """
    SELECT player_id, game_date, min, team_id,
           (season_type = 'regular' AND team_id IS NOT NULL) IS TRUE AS for_role
    FROM nba.player_game_stats
    WHERE game_date BETWEEN %s AND %s AND game_id IS NOT NULL
      AND (season_type IN ('regular', 'cup_final') OR season_type IS NULL)
"""
# The table's order, then the statuses that set no cap.
STATUS_ORDER = (*NEXT_GAME_CHANCE, *sorted(VERDICTS - set(NEXT_GAME_CHANCE)))


@dataclass(frozen=True)
class Sample:
    """One player on one game date, at one read: his verdict then, and whether he played."""

    game_date: date
    status: str
    played: bool
    regular: bool = False
    player_id: int = 0


# ------------------------------- the fit (pure) ------------------------------- #


def is_regular(minutes: Sequence[tuple], day: date) -> bool:
    """`minutes`: his games as (date, minutes, ...)."""
    recent = [m for d, m, *_ in minutes if day - timedelta(days=ROLE_DAYS) <= d < day]
    return len(recent) >= ROLE_GAMES and sum(recent) / len(recent) >= ROLE_MINUTES


def read_at(reports: Sequence[Report], game, at: datetime) -> Optional[str]:
    """The full verdict (ESPN fantasy's floor included) from what had been seen by `at`."""
    verdict = resolve([r for r in reports if r.observed_at <= at], game)
    return verdict.verdict if verdict else None


def fit(samples: Iterable[Sample], fixed: Mapping[str, float] = NEXT_GAME_CHANCE) -> dict[str, float]:
    """The fitted chance of each capped status: its share who played, pulled toward `fixed`."""
    played: dict[str, int] = defaultdict(int)
    seen: dict[str, int] = defaultdict(int)
    for s in samples:
        seen[s.status] += 1
        played[s.status] += s.played
    return {
        status: (played[status] + PRIOR * prior) / (seen[status] + PRIOR)
        for status, prior in fixed.items()
    }


def brier(samples: Sequence[Sample], chances: Mapping[str, float]) -> Optional[float]:
    """Mean squared gap between each scored sample's chance and what happened."""
    scored = [(chances[s.status], s.played) for s in samples if s.status in chances]
    if not scored:
        return None
    return sum((chance - played) ** 2 for chance, played in scored) / len(scored)


def split(dates: Sequence[date]) -> tuple[list[date], list[date]]:
    """The earlier two thirds of `dates` to fit on, the later third to check on."""
    ordered = sorted(set(dates))
    if len(ordered) < 2:
        return ordered, []
    cut = min(len(ordered) - 1, max(1, math.ceil(len(ordered) * FIT_SHARE)))
    return ordered[:cut], ordered[cut:]


def by_role(samples: Iterable[Sample], fixed: Mapping[str, float] = NEXT_GAME_CHANCE) -> dict[bool, dict[str, float]]:
    """Fitted chances for regulars (True) and for others (False)."""
    samples = list(samples)
    return {role: fit((s for s in samples if s.regular == role), fixed) for role in (True, False)}


def brier_by_role(samples: Sequence[Sample], tables: Mapping[bool, Mapping[str, float]]) -> Optional[float]:
    scored = [(tables[s.regular][s.status], s.played) for s in samples if s.status in tables[s.regular]]
    if not scored:
        return None
    return sum((chance - played) ** 2 for chance, played in scored) / len(scored)


def check(samples: Sequence[Sample], fixed: Mapping[str, float] = NEXT_GAME_CHANCE) -> StatusChanceCheck:
    fit_dates, test_dates = split([s.game_date for s in samples])
    if not test_dates:
        return StatusChanceCheck()
    first_test = test_dates[0]
    fit_on = [s for s in samples if s.game_date < first_test]
    test_on = [s for s in samples if s.game_date >= first_test]
    b_fixed = brier(test_on, fixed)
    b_status = brier(test_on, fit(fit_on, fixed))
    b_role = brier_by_role(test_on, by_role(fit_on, fixed))
    return StatusChanceCheck(
        fit_since=fit_dates[0],
        fit_until=fit_dates[-1],
        test_since=first_test,
        test_until=test_dates[-1],
        fit_players=sum(1 for s in fit_on if s.status in fixed),
        test_players=sum(1 for s in test_on if s.status in fixed),
        brier_fixed=_round(b_fixed),
        brier_status=_round(b_status),
        brier_role=_round(b_role),
        beats_fixed=b_fixed is not None and b_role is not None and b_role < b_fixed,
        role_helps=b_status is not None and b_role is not None and b_role < b_status,
    )


def group(samples: Sequence[Sample], status: str, fitted: Mapping[str, float]) -> StatusGroup:
    results = [s.played for s in samples if s.status == status]
    return StatusGroup(
        players=len(results),
        played=sum(results),
        share=_round(sum(results) / len(results)) if results else None,
        fitted=_round(fitted[status]) if status in fitted else None,
    )


def summarize(read: str, samples: Sequence[Sample], fixed: Mapping[str, float] = NEXT_GAME_CHANCE) -> StatusChanceRead:
    everyone = fit(samples, fixed)
    roles = by_role(samples, fixed)
    regulars = [s for s in samples if s.regular]
    others = [s for s in samples if not s.regular]
    seen = {s.status for s in samples}
    rows = [
        StatusChance(
            status=status,
            fixed=fixed.get(status),
            everyone=group(samples, status, everyone),
            regulars=group(regulars, status, roles[True]),
            others=group(others, status, roles[False]),
        )
        for status in STATUS_ORDER
        if status in fixed or status in seen
    ]
    return StatusChanceRead(read=read, statuses=rows, check=check(samples, fixed))


def team_on(lines: Sequence[tuple[date, float, Optional[str]]], day: date, fallback: Optional[str]) -> Optional[str]:
    """His team on `day` from his own lines (date order): that day's, else his last before it,
    else his first after it, else `fallback` (his profile's). Over a long window a player traded
    since keeps the team he was on."""
    before = after = None
    for d, _minutes, team in lines:
        if not team:
            continue
        if d == day:
            return team
        if d < day:
            before = team
        elif after is None:
            after = team
    return before or after or fallback


def _round(value: Optional[float]) -> Optional[float]:
    return None if value is None else round(value, 4)


# ------------------------------- the reads ------------------------------- #


def collect_samples(
    since: date, until: date, now: datetime, reads: Sequence[str] = READS
) -> tuple[dict[str, list[Sample]], set[date]]:
    """Every graded (player, game date) from `since` through `until` at each of `reads`, and the
    dates graded. A date's games count once their lines are in."""
    at_reads = set(reads)
    reports: dict[tuple[date, int], list[Report]] = defaultdict(list)
    opening: dict[date, dict[str, datetime]] = defaultdict(dict)
    for row in db.execute_sql(REPORTS_SQL, (since, until)).fetchall():
        game_date, (player_id, report) = row[0], _stored_report(row[1:])
        reports[(game_date, player_id)].append(report)
        if report.source == CLAIM:
            continue
        first = opening[game_date].get(report.source)
        if first is None or report.observed_at < first:
            opening[game_date][report.source] = report.observed_at

    slates = _slates(since, until)
    lines: dict[str, set[int]] = defaultdict(set)
    for game_id, player_id in db.execute_sql(PLAYED_SQL, (since, until)).fetchall():
        lines[game_id].add(player_id)
    minutes: dict[int, list[tuple[date, float, Optional[str]]]] = defaultdict(list)
    role_minutes: dict[int, list[tuple[date, float]]] = defaultdict(list)
    for player_id, game_date, played_min, team, for_role in db.execute_sql(
        MINUTES_SQL, (since - timedelta(days=ROLE_DAYS), until)
    ).fetchall():
        minutes[player_id].append((game_date, float(played_min or 0), team))
        if for_role:
            role_minutes[player_id].append((game_date, float(played_min or 0)))
    for lines_of in minutes.values():
        lines_of.sort(key=lambda line: line[0])
    _, teams = _players({pid for _, pid in reports})

    samples: dict[str, list[Sample]] = {read: [] for read in reads}
    graded_dates: set[date] = set()
    for (day, pid), rows in reports.items():
        slate = slates.get(day, Slate(day))
        tips = [g.tip for g in slate.games if g.tip is not None]
        if not tips:
            continue
        watched = [opening.get(day, {}).get(source) for source in WATCHED]
        if not all(at is not None and at < min(tips) for at in watched):
            continue
        if all(r.source == BOX for r in rows):
            continue        # named only by the box score's list at the tip, as the scorecard leaves him out
        box_game = next((r.game_id for r in rows if r.source == BOX and r.game_id), None)
        game = game_context(slate, team_on(minutes.get(pid, ()), day, teams.get(pid)), box_game)
        scheduled = slate.by_id(game.game_id)
        if not game.has_game or scheduled is None or scheduled.tip is None or scheduled.tip > now:
            continue
        played_ids = lines.get(scheduled.game_id)
        if played_ids is None:
            continue        # its lines are not in yet
        graded_dates.add(day)
        played = pid in played_ids
        regular = is_regular(role_minutes.get(pid, ()), day)
        before_tip = scheduled.tip - timedelta(microseconds=1)
        morning = min(datetime.combine(day, MORNING, tzinfo=ET), before_tip)
        for read, at in (("morning", morning), ("tip", before_tip)):
            if read not in at_reads:
                continue
            status = read_at(rows, game, at)
            if status is not None:
                samples[read].append(Sample(day, status, played, regular, pid))
    return samples, graded_dates


def build_status_chances(days: int = 60, now: Optional[datetime] = None) -> StatusChances:
    """The last `days` game dates, today's included (today's games count once their lines are in)."""
    days = max(1, min(days, MAX_DAYS))
    now = now or datetime.now(timezone.utc)
    until = nba_date_et(now)
    since = until - timedelta(days=days - 1)
    samples, graded_dates = collect_samples(since, until, now)

    reads = [summarize(read, samples[read]) for read in READS]
    return StatusChances(
        days=days,
        since=since,
        until=until,
        generated_at=now,
        available=bool(graded_dates),
        dates=len(graded_dates),
        prior=PRIOR,
        role_days=ROLE_DAYS,
        role_games=ROLE_GAMES,
        role_minutes=ROLE_MINUTES,
        reads=reads,
        gate_met=all(r.check.beats_fixed for r in reads),
    )
