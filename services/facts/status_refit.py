"""
The chance behind each injury status, refitted every morning (pricing engine step 8b).

A player with a status is priced on how often players like him went on to play. The fit is the
pricing engine's (features, `engine/src/status_fit.rs`, which says how it is made and when it is
adopted). This platform sends it the samples and stores what comes back in nba.status_chances, where
the engine reads the newest adopted one.

A sample is a player on one of the last `REFIT_DAYS` dates: his verdict at 10 AM ET, or at the tip
when that is earlier (what pickups, streams and most lineups are set on), and whether he played (a line
in nba.player_game_stats for the game). Telling what the verdict was then takes the availability
resolver replayed over the stored reports, the way the availability scorecard does it
(services/facts/availability_scorecard.py), which is why it is done here. As there, a player named only by the
box score's list at the tip is left out, and a date counts only when both ESPN sources were read before
its first tip and its games' lines are in.

What prices use today is on the dashboard's /model/chance page (services/facts/status_chances.py).

Each refit is stored, adopted or not, so the log of adoptions is the table itself. To stop the
engine reading any fitted table, unadopt the rows (`UPDATE nba.status_chances SET adopted = false`);
it then reads the hand-set chances alone.

Blocking DB: called from the morning build's own thread.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from typing import Optional, Sequence

from typestry import features

from cv_core.logging import get_correlation_id
from db.base import db
from pipelines.availability import Slate, _stored_report
from services.facts.transformers.availability import ET, Report, resolve
from services.facts.availability_scorecard import (
    BOX,
    CLAIM,
    PLAYED_SQL,
    REPORTS_SQL,
    WATCHED,
    _players,
    _slates,
    game_context,
)
from services.clients.engine_client import EngineClient

READ = "morning"
MORNING = time(10, 0)
REFIT_DAYS = 60
# How far before the first date a player's own lines still say which team he was on
TEAM_DAYS = 60

# Fantasy games only: a traded player's team on a date comes from them
TEAMS_SQL = """
    SELECT player_id, game_date, team_id
    FROM nba.player_game_stats
    WHERE game_date BETWEEN %s AND %s AND game_id IS NOT NULL
      AND (season_type IN ('regular', 'cup_final') OR season_type IS NULL)
"""

EXISTS_SQL = "SELECT to_regclass('nba.status_chances') IS NOT NULL"
FITTED_TODAY_SQL = "SELECT 1 FROM nba.status_chances WHERE fitted_on = %s LIMIT 1"
INSERT_SQL = """
    INSERT INTO nba.status_chances (fitted_on, since, until, dates, read, chances, samples, test_players,
                                    brier_fixed, brier_fitted, adopted, pipeline_run_id)
    VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, %s, %s)
    RETURNING id
"""


class NoRefit(RuntimeError):
    """The engine could not fit the day's: the table in use stays."""


def table_exists() -> bool:
    return bool(db.execute_sql(EXISTS_SQL).fetchone()[0])


def refitted_on(day: date) -> bool:
    return db.execute_sql(FITTED_TODAY_SQL, (day,)).fetchone() is not None


def store_refit(found: features.StatusFit, day: date, dates: list[date], run_id=None) -> int:
    """`dates`: the ones graded, in order."""
    seen = {role: {status: [s["players"], s["played"]] for status, s in by.items()}
            for role, by in found["samples"].items()}
    cursor = db.execute_sql(INSERT_SQL, (
        day, dates[0] if dates else None, dates[-1] if dates else None, len(dates), READ,
        json.dumps(found["chances"]), json.dumps(seen), found["test_players"], found["brier_fixed"],
        found["brier_fitted"], found["adopted"], str(run_id) if run_id else None,
    ))
    return int(cursor.fetchone()[0])


def team_on(lines: Sequence[tuple[date, Optional[str]]], day: date, fallback: Optional[str]) -> Optional[str]:
    """His team on `day` from his own lines (date order): that day's, else his last before it,
    else his first after it, else `fallback` (his profile's). Over a long window a player traded
    since keeps the team he was on."""
    before = after = None
    for d, team in lines:
        if not team:
            continue
        if d == day:
            return team
        if d < day:
            before = team
        elif after is None:
            after = team
    return before or after or fallback


def collect_samples(since: date, until: date, now: datetime) -> tuple[list[features.StatusSample], set[date]]:
    """Every graded (player, game date) from `since` through `until`, and the dates graded."""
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
    teams_by_day: dict[int, list[tuple[date, Optional[str]]]] = defaultdict(list)
    for player_id, game_date, team in db.execute_sql(
        TEAMS_SQL, (since - timedelta(days=TEAM_DAYS), until)
    ).fetchall():
        teams_by_day[player_id].append((game_date, team))
    for lines_of in teams_by_day.values():
        lines_of.sort(key=lambda line: line[0])
    _, teams = _players({pid for _, pid in reports})

    samples: list[features.StatusSample] = []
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
        game = game_context(slate, team_on(teams_by_day.get(pid, ()), day, teams.get(pid)), box_game)
        scheduled = slate.by_id(game.game_id)
        if not game.has_game or scheduled is None or scheduled.tip is None or scheduled.tip > now:
            continue
        played_ids = lines.get(scheduled.game_id)
        if played_ids is None:
            continue        # its lines are not in yet
        graded_dates.add(day)
        morning = min(datetime.combine(day, MORNING, tzinfo=ET), scheduled.tip - timedelta(microseconds=1))
        # the full verdict, ESPN fantasy's floor included, from what had been seen by then
        verdict = resolve([r for r in rows if r.observed_at <= morning], game)
        if verdict is not None:
            samples.append({"player_id": pid, "game_date": day.isoformat(), "status": verdict.verdict,
                            "played": pid in played_ids})
    return samples, graded_dates


def refit_once(day: date, now: datetime, engine: EngineClient, run_id=None) -> Optional[tuple[int, features.StatusFit]]:
    """The day's refit on the `REFIT_DAYS` dates before it, stored, adopted or not: (its id, the fit).
    None when the day has one already, or there is no table to store it in."""
    if not table_exists() or refitted_on(day):
        return None
    samples, dates = collect_samples(day - timedelta(days=REFIT_DAYS), day - timedelta(days=1), now)
    fitted = engine.status_fit(samples, correlation_id=get_correlation_id())
    if fitted.fit is None:
        raise NoRefit(fitted.reason)
    return store_refit(fitted.fit, day, sorted(dates), run_id), fitted.fit
