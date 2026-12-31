"""
The chance behind each injury status, as prices use it today: for the dashboard's /model/chance page.

The engine reads the newest fit adopted (nba.status_chances, which services/facts/status_refit.py writes each
morning), and the chance set by hand (`cv_core.availability.NEXT_GAME_CHANCE`) for a status the fit has no
number for. This reads the same row the same way, and fits nothing. An out is a sure miss to the engine,
so no fit ever gives it a chance.

Blocking DB: call `build` through `run_in_db_thread`.
"""

from __future__ import annotations

from typing import Optional

from cv_core.availability import NEXT_GAME_CHANCE
from db.base import db
from schemas.model_status import ModelStatusChance, ModelStatusChances, ModelStatusRole

IN_USE_SQL = """
    SELECT fitted_on, since, until, dates, chances, samples, test_players, brier_fixed, brier_fitted
    FROM nba.status_chances WHERE adopted ORDER BY id DESC LIMIT 1
"""
NEWEST_SQL = "SELECT fitted_on, adopted FROM nba.status_chances ORDER BY id DESC LIMIT 1"


def build() -> ModelStatusChances:
    row = db.execute_sql(IN_USE_SQL).fetchone()
    fitted_on, since, until, dates, chances, samples, test_players, hand_set, fitted = row or (
        None, None, None, 0, {}, {}, 0, None, None)
    newest = db.execute_sql(NEWEST_SQL).fetchone()
    return ModelStatusChances(
        fitted_on=fitted_on,
        since=since,
        until=until,
        dates=dates,
        test_players=test_players,
        brier_hand_set=hand_set,
        brier_fitted=fitted,
        passed_over=newest[0] if newest and not newest[1] else None,
        statuses=[
            ModelStatusChance(
                status=status,
                hand_set=by_hand,
                regulars=_role("regular", status, by_hand, chances, samples),
                others=_role("other", status, by_hand, chances, samples),
            )
            for status, by_hand in NEXT_GAME_CHANCE.items()
        ],
    )


def _role(role: str, status: str, by_hand: float, chances: dict, samples: dict) -> ModelStatusRole:
    found: Optional[float] = chances.get(role, {}).get(status)
    players, played = samples.get(role, {}).get(status, (0, 0))
    return ModelStatusRole(chance=by_hand if found is None else found, fitted=found is not None,
                           players=players, played=played)
