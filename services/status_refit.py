"""
The chance behind each injury status, refitted every morning (pricing engine step 8b).

A player with a status is priced on how often players like him went on to play. The fit is the
pricing engine's (features, `engine/src/status_fit.rs`, which says how it is made and when it is
adopted). This platform sends it the samples and stores what comes back in nba.status_chances, where
the engine reads the newest adopted one.

A sample is a player on one of the last `REFIT_DAYS` dates: his verdict at 10 AM ET (what pickups,
streams and most lineups are set on) and whether he played. Telling what the verdict was then takes
the availability resolver replayed over the stored reports (`status_chances.collect_samples`), which
is why it is done here.

Each refit is stored, adopted or not, so the log of adoptions is the table itself. To stop the
engine reading any fitted table, unadopt the rows (`UPDATE nba.status_chances SET adopted = false`);
it then reads the hand-set chances alone.

Blocking DB: called from the morning build's own thread.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from typing import Optional

from typestry import features

from cv_core.logging import get_correlation_id
from db.base import db
from services.engine_client import EngineClient
from services.status_chances import collect_samples

READ = "morning"
REFIT_DAYS = 60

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


def refit_once(day: date, now: datetime, engine: EngineClient, run_id=None) -> Optional[tuple[int, features.StatusFit]]:
    """The day's refit on the `REFIT_DAYS` dates before it, stored, adopted or not: (its id, the fit).
    None when the day has one already, or there is no table to store it in."""
    if not table_exists() or refitted_on(day):
        return None
    graded, dates = collect_samples(day - timedelta(days=REFIT_DAYS), day - timedelta(days=1), now, reads=(READ,))
    samples: list[features.StatusSample] = [
        {"player_id": s.player_id, "game_date": s.game_date.isoformat(), "status": s.status, "played": s.played}
        for s in graded[READ]
    ]
    fitted = engine.status_fit(samples, correlation_id=get_correlation_id())
    if fitted.fit is None:
        raise NoRefit(fitted.reason)
    return store_refit(fitted.fit, day, sorted(dates), run_id), fitted.fit
