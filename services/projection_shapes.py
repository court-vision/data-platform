"""
What the preseason projection is asked with and answered in, as this platform
carries it: a season of a player's history, ESPN's line, a curated adjustment
resolved to numbers, the fitted coefficients, and a projected line at each
stage. With them, the layout of a stored line (`Projection.line`) and the
season and calendar helpers the reads share.

Shapes only. Since step 6b of "Facts in Python, processing in Rust" the pricing
engine in the features service works every line out (`engine/src/preseason.rs`
there): the cv-projection pipeline and the projections editor read the inputs
(`services.projection_inputs`), send them with the coefficients
(`services.engine_client`), and store or show what comes back.

The Python copy of the model is not part of the service. It lives in
`fits/projection_model.py`, for the offline fits that measure it on past
seasons, and reads these same shapes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Collection, Mapping, Optional, Sequence

# Every per-minute stat the model carries. The projection table stores the
# first twelve plus minutes; oreb/dreb feed the role cells.
RATE_KEYS: tuple[str, ...] = (
    "pts", "reb", "ast", "stl", "blk", "tov", "fgm", "fga",
    "fg3m", "fg3a", "ftm", "fta", "oreb", "dreb",
)
LINE_KEYS: tuple[str, ...] = RATE_KEYS[:12]

SEASON_GAMES = 82
SHORT_SEASONS: dict[int, int] = {2019: 71, 2020: 72}     # COVID seasons, by start year


def season_start(season: str) -> int:
    """'2025-26' -> 2025."""
    return int(str(season)[:4])


def season_label(start: int) -> str:
    """2025 -> '2025-26'."""
    return f"{start}-{str(start + 1)[-2:]}"


def season_games(start: int) -> int:
    return SHORT_SEASONS.get(start, SEASON_GAMES)


@dataclass(frozen=True)
class HistoryRow:
    """One regular season, totals (nba.player_history)."""

    player_id: int
    season: int                          # start year
    gp: int
    minutes: float
    totals: Mapping[str, float]          # RATE_KEYS plus dd2/td3
    age: Optional[float] = None
    from_year: Optional[int] = None

    @property
    def games_fraction(self) -> float:
        return min(self.gp / season_games(self.season), 1.0)

    @property
    def mpg(self) -> float:
        return self.minutes / self.gp if self.gp else 0.0

    def exp_in(self, start: int) -> Optional[int]:
        return (start - self.from_year) if self.from_year is not None else None


@dataclass(frozen=True)
class Coefficients:
    """Everything fitted or chosen, with where it came from."""

    curve: Mapping[str, Mapping[str, float]]         # bucket -> {stat: factor, "MPG": delta}
    gp_beta: Sequence[float]
    weights: Sequence[float] = (7.0, 2.0, 1.0)
    reg_minutes: float = 600.0
    reg_games: float = 20.0
    gp_mean: float = 0.72
    gp_shrink: float = 0.5
    espn_weight: float = 0.5
    # Rookie-season games fraction of top-10 picks, drafts 2012-2025, a whole
    # missed season counted as 0 (picks 1-5: 0.780, picks 6-10: 0.757; nba_api
    # DraftHistory x season totals, measured 2026-10-01). Lottery picks play
    # more than the typical player — 63 games against 59 — and the ones who
    # earn 24+ minutes average 69.
    rookie_gp_mean: float = 0.77
    version: str = "unversioned"

    @classmethod
    def from_json(cls, doc: Mapping) -> "Coefficients":
        return cls(
            curve=doc["curve"],
            gp_beta=tuple(doc["gp_beta"]),
            weights=tuple(doc.get("weights", (7.0, 2.0, 1.0))),
            reg_minutes=float(doc.get("reg_minutes", 600.0)),
            reg_games=float(doc.get("reg_games", 20.0)),
            gp_mean=float(doc.get("gp_mean", 0.72)),
            gp_shrink=float(doc.get("gp_shrink", 0.5)),
            espn_weight=float(doc.get("espn_weight", 0.5)),
            rookie_gp_mean=float(doc.get("rookie_gp_mean", 0.77)),
            version=str(doc.get("version", "unversioned")),
        )


@dataclass(frozen=True)
class EspnLine:
    """ESPN's projection for the target season (nba.player_projections, source espn)."""

    per_game: Mapping[str, float]        # LINE_KEYS
    minutes: Optional[float]
    games: Optional[float]


@dataclass(frozen=True)
class Adjustment:
    """A curated change (nba.projection_adjustments), already resolved to numbers."""

    id: Optional[int] = None
    minutes: Optional[float] = None
    games: Optional[float] = None
    games_available: Optional[float] = None      # team games on/after return_date, when one is set
    usage: Optional[float] = None
    rates: Mapping[str, float] = field(default_factory=dict)


@dataclass
class Projection:
    player_id: int
    minutes: float
    games: float
    per_game: dict[str, float]
    dd_rate: float = 0.0
    td_rate: float = 0.0
    components: dict = field(default_factory=dict)

    def line(self) -> dict[str, float]:
        """The row nba.player_projections stores: LINE_KEYS plus min, per game."""
        out = {k: round(self.per_game.get(k, 0.0), 2) for k in LINE_KEYS}
        out["min"] = round(self.minutes, 2)
        return out


@dataclass
class Breakdown:
    """One player's projection at each stage, for the editor to show side by side."""

    player_id: int
    statistical: Optional[Projection]       # history alone; None for a player with no NBA minutes
    espn: Optional[EspnLine]                # ESPN's line; None where ESPN projects nobody
    blended: Projection                     # the two combined, before any adjustment
    final: Projection                       # with his adjustment applied: what is published


def team_games_after(day: date, per_day: Mapping[date, Collection[str]], team: Optional[str]) -> Optional[int]:
    """Games `team` plays on or after `day` (the per-day calendar), or None without a team."""
    if not team:
        return None
    return sum(1 for d, teams in per_day.items() if d >= day and team in teams)
