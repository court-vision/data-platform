"""
What the pricing engine said of tonight's games, kept as the day goes
(nba.night_prices).

The engine prices the league again whenever something it reads changes: a
verdict, a note, the schedule. A user sees the newest price, and the engine
keeps only a few states, in memory. So once it has published one, gofer calls
here, and what moved is written down: every player's first price of the day,
then each later one that had moved enough to matter, until his game tips off.
The dashboard's Model page sets them beside what he did.

Most reruns move most players by almost nothing (one injury shifts the whole
league's level a hair), so a price is kept only when it is `POINTS_MOVED` points
or `CHANCE_MOVED` of chance from the last one kept. Small moves still add up:
each is measured from the price kept, not from the one before it.

Nothing is kept before the morning's projection is stored: the prices until
then are yesterday's model on a new day.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Mapping, Optional

from cv_core.scoring_vocab import DEFAULT_POINT_WEIGHTS

from core.locks import NAMESPACE, lock_key
from cv_core.nba_calendar import EASTERN, fantasy_day, fantasy_day_start
from db.base import db
from cv_core.db.models.nba import Game
from db.models.nba import NightPrice
from pipelines.live_projection import SOURCE
from services.clients.engine_client import Price, PricedNight

# How far a price has to move from the last one kept to be kept too
POINTS_MOVED = 1.0
CHANCE_MOVED = 0.05

WRITE_LOCK = "night_prices_write"

PROJECTED_SQL = """
    SELECT player_id FROM nba.player_projections
    WHERE source = %s AND as_of_date = %s AND raw->>'team' = ANY(%s)
    ORDER BY player_id
"""


@dataclass(frozen=True)
class ToPrice:
    """Whose games can still be priced: everyone projected that morning whose team has yet to tip off."""

    day: date
    players: tuple[int, ...] = ()
    teams: tuple[str, ...] = ()
    # Set once the day has no game left to tip off: nothing can be kept before the next day begins
    rest_until: Optional[datetime] = None


@dataclass(frozen=True)
class Kept:
    """The last price kept of a player's game."""

    chance: float
    points: float


def points_of(line: Mapping[str, Any]) -> float:
    """A line at Court Vision's standard scoring."""
    return sum(weight * line[stat] for stat, weight in DEFAULT_POINT_WEIGHTS.items())


def worth_keeping(last: Optional[Kept], price: Price) -> bool:
    if last is None:
        return True
    return (_moved(last.points, points_of(price.line), POINTS_MOVED)
            or _moved(last.chance, price.chance, CHANCE_MOVED))


def _moved(last: float, now: float, by: float) -> bool:
    """Rounded, because 0.95 to 0.90 is a hair under 0.05 in floats."""
    return round(abs(now - last), 6) >= by


def teams_to_play(day: date, now: datetime) -> list[str]:
    """The teams whose game on `day` has not tipped off. A game with no tip time yet has not."""
    games = Game.select(Game.home_team, Game.away_team, Game.start_time_et).where(
        (Game.game_date == day) & (Game.status == "scheduled"))
    return sorted({
        team for game in games
        if game.start_time_et is None or now < EASTERN.localize(datetime.combine(day, game.start_time_et))
        for team in (game.home_team_id, game.away_team_id)
    })


def to_price(now: datetime) -> ToPrice:
    day = fantasy_day(now)
    teams = teams_to_play(day, now)
    if not teams:
        return ToPrice(day, rest_until=fantasy_day_start(day + timedelta(days=1)))
    return ToPrice(day, tuple(pid for (pid,) in db.execute_sql(PROJECTED_SQL, (SOURCE, day, teams)).fetchall()),
                   tuple(teams))


def keep(day: date, night: PricedNight, now: datetime) -> int:
    """
    Store the prices that are worth keeping, and say how many were. Two calls
    can overlap (gofer asks again when an answer is slow), so one waits for the
    other's rows: both would otherwise keep the same move.
    """
    with db.atomic():
        db.execute_sql("SELECT pg_advisory_xact_lock(%s, %s)", (NAMESPACE, lock_key(WRITE_LOCK)))
        last = {pid: Kept(prices[-1].chance, prices[-1].points) for pid, prices in NightPrice.of(day).items()}
        rows = [_row(day, night.state, price, now) for price in night.prices
                if worth_keeping(last.get(price.player_id), price)]
        if rows:
            NightPrice.insert_many(rows).execute()
    return len(rows)


def _row(day: date, state: int, price: Price, now: datetime) -> dict:
    return {
        "game_date": day, "player_id": price.player_id, "priced_at": now, "team": price.team,
        "chance": price.chance, "minutes": price.minutes, "points": points_of(price.line), "line": price.line,
        "state": state,
    }
