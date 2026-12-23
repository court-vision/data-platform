"""
The facts a morning of the live projection is read from, as this platform
carries them: a box-score line, a player's preseason projection, and what is
known about an absence.

Shapes only, with no arithmetic and nothing imported. The numbers are the
pricing engine's (the features service; "Facts in Python, processing in Rust"):
it makes the same reads itself and works every projection out. This platform
loads these facts for what it decides on its own (`services.live_projection_inputs`):
when a morning may be built, how a note stands, what the analyst's reads are
shown.

The Python copy of the model that prices them is not part of the service. It
lives in `fits/`, for the offline coefficient fits, and reads these same shapes.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Mapping, Optional

# The stats a line carries, per game (nba.player_projections' columns, minus min)
LINE_KEYS: tuple[str, ...] = (
    "pts", "reb", "ast", "stl", "blk", "tov", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta",
)


@dataclass(frozen=True)
class BoxLine:
    """One player's regular-season game (nba.player_game_stats)."""

    player_id: int
    team: str
    game_id: str
    game_date: date
    minutes: float
    stats: Mapping[str, float]                  # LINE_KEYS


@dataclass(frozen=True)
class Prior:
    """What was expected of him before the season: the preseason projection, per game."""

    minutes: float
    games: Optional[float]                      # of a full season; None when the projection gave none
    per_game: Mapping[str, float]               # LINE_KEYS


@dataclass(frozen=True)
class Availability:
    """What is known about an absence beyond the box scores."""

    out_next: bool = False                      # ruled out of his team's next game
    return_date: Optional[date] = None          # expected back on this day
    out_for_season: bool = False
    out_now: bool = False                       # out as of this morning, whatever the box scores say (a note)


@dataclass(frozen=True)
class Word:
    """What the injury reports say about a player's next game when no status puts it in doubt."""

    was_out: bool = False                       # they had him out of (or doubtful for) his team's last game
    filed: bool = False                         # his team's report for its next game is in
    available: bool = False                     # they name him available for it
