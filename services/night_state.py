"""
Where a game night stands, for the durable flow that runs it (schemas/flows.NightState): read after a
live-stats run and once the night is over, and handed on by gofer's clock. Blocking DB.
"""

from __future__ import annotations

from datetime import date, timezone

from db.base import db
from pipelines.live_game_stats import LIVE_STATS_PIPELINE
from schemas.flows import NightState

# Only live stats' own lines: the night's batch writes over them, and says so itself
LINES_AT_SQL = """
    SELECT max(s.updated_at)
    FROM nba.player_game_stats s
    JOIN nba.pipeline_runs r ON r.id = s.pipeline_run_id
    WHERE s.game_date = %s AND r.pipeline_name = %s
"""


def night_state(night: date, final: bool) -> NightState:
    """`final`: every game of the night is final and stored, as the caller has found."""
    lines_at = db.execute_sql(LINES_AT_SQL, (night, LIVE_STATS_PIPELINE)).fetchone()[0]
    if lines_at is not None and lines_at.tzinfo is None:
        lines_at = lines_at.replace(tzinfo=timezone.utc)
    return NightState(night=night, final=final, lines_at=lines_at)
