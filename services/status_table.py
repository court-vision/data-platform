"""
What the fits of the chance behind each injury status share (services/status_chances.py,
services/status_refit.py): the two roles a chance is fitted for, and whether the table the refits
are stored in is there. The pricing engine reads the newest adopted one (features,
`engine/src/load.rs`), and there a status with no number takes the hand-set chance
(`cv_core.availability.NEXT_GAME_CHANCE`).
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Sequence

from db.base import db

REGULAR, OTHER = "regular", "other"
ROLES = (REGULAR, OTHER)
# A regular: `ROLE_GAMES` or more games in the `ROLE_DAYS` days before, at `ROLE_MINUTES` or more a game
ROLE_DAYS = 60
ROLE_GAMES = 3
ROLE_MINUTES = 15.0

EXISTS_SQL = "SELECT to_regclass('nba.status_chances') IS NOT NULL"


def is_regular(minutes: Sequence[tuple], day: date) -> bool:
    """`ROLE_GAMES` or more games in the `ROLE_DAYS` days before `day`, at `ROLE_MINUTES` or more a
    game. `minutes`: his games as (date, minutes, ...)."""
    recent = [m for d, m, *_ in minutes if day - timedelta(days=ROLE_DAYS) <= d < day]
    return len(recent) >= ROLE_GAMES and sum(recent) / len(recent) >= ROLE_MINUTES


def table_exists() -> bool:
    return bool(db.execute_sql(EXISTS_SQL).fetchone()[0])
