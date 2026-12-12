"""
The chance behind each injury status, refitted every morning (pricing engine step 8b).

Step 8a (services/status_chances.py) fitted these in shadow for the dashboard. Here the morning
build refits them once a day, before it builds, and stores the table in nba.status_chances
(backend migration 0068). The projection reads the newest adopted table, here and in the engine
(features `engine/src/load.rs`), so a player with a status is priced on how often players like
him went on to play.

The fit: each (player, game date) of the last `REFIT_DAYS` dates, his verdict at 10 AM ET (8a's
morning read: what pickups, streams and most lineups are set on), graded by whether he played,
and split by role as 8a splits it (a regular has 3 or more games in the 60 days before, at 15 or
more minutes a game). A status's chance for a role is the share who played, kept only when the
status was seen `MIN_SAMPLES` times or more. A status with too few games gets no number, and the
projection reads the hand-set chance for it (`services.status_table.FIXED`): the plan's Design
tab had it priced as no tag, but the backend no longer caps prices by status (James, 2026-12-12),
so that would price a doubtful player as healthy. There is no pull toward the hand-set table
where a number is fitted: the engine's chances are honest ones.

"out" is not fitted: the projection already reads it as a certain miss. Its morning samples are
mostly ESPN fantasy's floor carrying the previous game's OUT into the morning, which is a
question for the resolver, not for this fit. "available" sets nothing either.

Adoption: fitted on the earlier two thirds of the dates and scored on the later third (the Brier
score over the samples it has a number for), the table must beat the hand-set one on the same
samples. "Better than the current one" is read as better than the hand-set table: the table in
use was fitted on most of the dates the check holds out, so it would always look good against
them. The table stored is then fitted on every date. Each refit is stored, adopted or not, so the
log of adoptions is the table itself. To stop the projection reading any fitted table, unadopt
the rows (`UPDATE nba.status_chances SET adopted = false`); the engine and the build then read
the hand-set chances alone.

Blocking DB: called from the morning build's own thread.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Mapping, Optional, Sequence

from cv_core.availability import NEXT_GAME_CHANCE
from db.base import db
from services.status_chances import Sample, collect_samples, split
from services.status_table import OTHER, REGULAR, ROLES, table_exists

READ = "morning"
REFIT_DAYS = 60
MIN_SAMPLES = 20
DECIMALS = 4
FITTED_STATUSES = ("doubtful", "questionable", "day_to_day", "probable")

FITTED_TODAY_SQL = "SELECT 1 FROM nba.status_chances WHERE fitted_on = %s LIMIT 1"
INSERT_SQL = """
    INSERT INTO nba.status_chances (fitted_on, since, until, dates, read, chances, samples, test_players,
                                    brier_fixed, brier_fitted, adopted, pipeline_run_id)
    VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, %s, %s)
    RETURNING id
"""


@dataclass(frozen=True)
class Refit:
    fitted_on: date
    since: Optional[date]
    until: Optional[date]
    dates: int
    chances: dict[str, dict[str, float]]
    samples: dict[str, dict[str, list[int]]]
    test_players: int = 0
    brier_fixed: Optional[float] = None
    brier_fitted: Optional[float] = None
    adopted: bool = False
    id: Optional[int] = field(default=None, compare=False)


# ------------------------------- the fit (pure) ------------------------------- #


def role(sample: Sample) -> str:
    return REGULAR if sample.regular else OTHER


def counts(samples: Sequence[Sample]) -> dict[str, dict[str, list[int]]]:
    """role -> status -> [players, played], every status seen."""
    out: dict[str, dict[str, list[int]]] = {r: {} for r in ROLES}
    for s in samples:
        seen = out[role(s)].setdefault(s.status, [0, 0])
        seen[0] += 1
        seen[1] += int(s.played)
    return {r: dict(sorted(by_status.items())) for r, by_status in out.items()}


def fit_table(samples: Sequence[Sample]) -> dict[str, dict[str, float]]:
    """role -> status -> the share who played, for the fitted statuses seen `MIN_SAMPLES` times or more."""
    seen = counts(samples)
    out: dict[str, dict[str, float]] = {}
    for r in ROLES:
        out[r] = {}
        for status in FITTED_STATUSES:
            n, played = seen[r].get(status, (0, 0))
            if n >= MIN_SAMPLES:
                out[r][status] = round(played / n, DECIMALS)
    return out


def holdout(samples: Sequence[Sample], fixed: Mapping[str, float] = NEXT_GAME_CHANCE) -> tuple[int, Optional[float], Optional[float]]:
    """Fit on the earlier two thirds of the dates, score the later third: (samples scored, the
    hand-set table's Brier on them, the fitted table's). Scored: a fitted status with a number."""
    _fit_dates, test_dates = split([s.game_date for s in samples])
    if not test_dates:
        return 0, None, None
    first_test = test_dates[0]
    table = fit_table([s for s in samples if s.game_date < first_test])
    scored = [
        (table[role(s)][s.status], fixed[s.status], s.played)
        for s in samples
        if s.game_date >= first_test and s.status in table[role(s)]
    ]
    if not scored:
        return 0, None, None
    fitted = sum((chance - played) ** 2 for chance, _f, played in scored) / len(scored)
    hand = sum((f - played) ** 2 for _c, f, played in scored) / len(scored)
    return len(scored), round(hand, 6), round(fitted, 6)


def refit(samples: Sequence[Sample], dates: Sequence[date], fitted_on: date) -> Refit:
    """The day's refit of `samples` (graded on `dates`), adopted when it beats the hand-set table held out."""
    tested, b_fixed, b_fitted = holdout(samples)
    chances = fit_table(samples)
    adopted = (b_fixed is not None and b_fitted is not None and b_fitted < b_fixed
               and any(chances[r] for r in ROLES))
    return Refit(
        fitted_on=fitted_on,
        since=min(dates) if dates else None,
        until=max(dates) if dates else None,
        dates=len(set(dates)),
        chances=chances,
        samples=counts(samples),
        test_players=tested,
        brier_fixed=b_fixed,
        brier_fitted=b_fitted,
        adopted=adopted,
    )


# ------------------------------- the reads and the store ------------------------------- #


def refitted_on(day: date) -> bool:
    return db.execute_sql(FITTED_TODAY_SQL, (day,)).fetchone() is not None


def store_refit(found: Refit, run_id=None) -> int:
    cursor = db.execute_sql(INSERT_SQL, (
        found.fitted_on, found.since, found.until, found.dates, READ, json.dumps(found.chances),
        json.dumps(found.samples), found.test_players, found.brier_fixed, found.brier_fitted, found.adopted,
        str(run_id) if run_id else None,
    ))
    return int(cursor.fetchone()[0])


def refit_status_chances(day: date, now: datetime, run_id=None) -> Refit:
    """Refit on the `REFIT_DAYS` dates before `day` and store it, adopted or not."""
    samples, dates = collect_samples(day - timedelta(days=REFIT_DAYS), day - timedelta(days=1), now, reads=(READ,))
    found = refit(samples[READ], sorted(dates), day)
    return Refit(**{**found.__dict__, "id": store_refit(found, run_id)})


def refit_once(day: date, now: datetime, run_id=None) -> Optional[Refit]:
    """The day's refit, unless the day has one already (or there is no table to store it in)."""
    if not table_exists() or refitted_on(day):
        return None
    return refit_status_chances(day, now, run_id)
