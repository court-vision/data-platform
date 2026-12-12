"""
The adopted chance-by-status table (nba.status_chances, pricing engine step 8b), as the live
projection reads it. services/status_refit.py fits and stores the tables; this module only reads,
so the projection's inputs import nothing of the fit.

A status the adopted table has no number for (too few games to fit it, for that role) takes the
hand-set chance (`cv_core.availability.NEXT_GAME_CHANCE`), and so does every status when no table
is adopted. The backend no longer caps prices by those (James, 2026-12-12: drop the caps), so the
projection is where a doubtful player is kept from pricing as healthy. Out is not here: the
projection reads it as a certain miss of his next game, and the backend still caps by it.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Mapping, Optional, Sequence

from cv_core.availability import NEXT_GAME_CHANCE
from db.base import db

REGULAR, OTHER = "regular", "other"
ROLES = (REGULAR, OTHER)
# A regular: `ROLE_GAMES` or more games in the `ROLE_DAYS` days before, at `ROLE_MINUTES` or more a game
ROLE_DAYS = 60
ROLE_GAMES = 3
ROLE_MINUTES = 15.0
# The hand-set chance of each status the projection reads, where nothing fitted one
FIXED: Mapping[str, float] = {status: chance for status, chance in NEXT_GAME_CHANCE.items() if status != "out"}

EXISTS_SQL = "SELECT to_regclass('nba.status_chances') IS NOT NULL"
ADOPTED_SQL = "SELECT id FROM nba.status_chances WHERE adopted ORDER BY id DESC LIMIT 1"
# The chances as float8 in SQL, so the engine (features engine/src/load.rs) reads the very same doubles
CHANCES_SQL = """
    SELECT r.key, s.key, s.value::float8
    FROM nba.status_chances t, jsonb_each(t.chances) r, jsonb_each(r.value) s
    WHERE t.id = %s
"""


@dataclass(frozen=True)
class StatusTable:
    """An adopted table: role ("regular", "other") -> status -> the chance he plays his game.
    `id` None: none adopted, the hand-set chances alone."""

    id: Optional[int] = None
    chances: Mapping[str, Mapping[str, float]] = field(default_factory=dict)

    def chance(self, status: str, regular: bool) -> Optional[float]:
        """The fitted chance for his role, else the hand-set one; None for a status with neither
        (out, available)."""
        fitted = self.chances.get(REGULAR if regular else OTHER, {}).get(status)
        return fitted if fitted is not None else FIXED.get(status)


def is_regular(minutes: Sequence[tuple], day: date) -> bool:
    """`ROLE_GAMES` or more games in the `ROLE_DAYS` days before `day`, at `ROLE_MINUTES` or more a
    game. `minutes`: his games as (date, minutes, ...)."""
    recent = [m for d, m, *_ in minutes if day - timedelta(days=ROLE_DAYS) <= d < day]
    return len(recent) >= ROLE_GAMES and sum(recent) / len(recent) >= ROLE_MINUTES


def table_exists() -> bool:
    return bool(db.execute_sql(EXISTS_SQL).fetchone()[0])


def adopted_table() -> StatusTable:
    """The newest adopted table; the hand-set chances alone when none is adopted (or there is no
    table yet: the backend's migration has not run)."""
    if not table_exists():
        return StatusTable()
    row = db.execute_sql(ADOPTED_SQL).fetchone()
    if row is None:
        return StatusTable()
    chances: dict[str, dict[str, float]] = defaultdict(dict)
    for role, status, chance in db.execute_sql(CHANCES_SQL, (row[0],)).fetchall():
        chances[role][status] = float(chance)
    return StatusTable(id=int(row[0]), chances=dict(chances))
