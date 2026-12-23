"""
A game's plays as they happen: what POST /v1/internal/live-plays is asked and answers.

gofer's clock asks for the games a live-stats answer named (`plays_due`) and hands the changes to the
live wire, which sends them to whoever subscribed: a screen with that game open today, a feed of one
team's players or a terminal later. A change stands on its own (the game, its revision, whole plays),
so a subscriber needs nothing but the plays it already has.

Part of this service's contract, like schemas/live_stats.py, whose rules on changing a message hold here.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Optional

from pydantic import Field

from .common import ApiStatus
from .live_stats import Message, NbaGameId, NbaPlayerId

type GamePlayId = Annotated[int, Field(description="a play within its game: the NBA's action number")]


class LivePlaysRequest(Message):
    """Which games to read the plays of."""

    game_date: date
    """the night, an Eastern date"""
    games: list[NbaGameId]


class GamePlay(Message):
    """One play, in Court Vision's words: the fields of the backend's GET /v1/games/{date}/{game_id}/plays,
    so a screen can lay it over the answer it holds, and when it happened."""

    play_id: GamePlayId
    position: int
    """its place in the game: plays sorted by this are in order. A late entry gets the place it belongs in"""
    period: int
    """1-4, then 5 and up for overtimes"""
    clock: str
    """time left in the period, an ISO 8601 duration as the NBA writes it (PT07M23.00S)"""
    kind: str
    """the NBA's word: 2pt, 3pt, heave, freethrow, rebound, steal, block, turnover, foul, violation,
    substitution, timeout, jumpball, period, game; others can appear"""
    team: Optional[str]
    """whose play it is; null for the game's own, such as a period's end"""
    player_id: Optional[NbaPlayerId]
    """null for a team's play"""
    player: Optional[str]
    """his name as the NBA shortens it (V. Wembanyama)"""
    words: str
    """what happened, without the player's name"""
    note: Optional[str]
    """what goes beside it: the assist, his points so far"""
    made: Optional[bool]
    """whether a shot or a free throw went in; null for any other play"""
    points: int
    """points it scored"""
    home_score: int
    """after it"""
    away_score: int
    players: list[NbaPlayerId]
    """everyone in it: whose play it is, the assister, the fouled"""
    happened_at: Optional[datetime]


class PlaysChange(Message):
    """What changed in one game's plays, from the revision before `rev`."""

    game_id: NbaGameId
    game_date: str
    """the night, an Eastern date (YYYY-MM-DD)"""
    rev: int
    """Each change adds one. A subscriber at `rev` - 1 lays this over what it has; one further back has
    missed a change and reads the game again. The first is 1, on no plays."""
    final: bool
    """the game is over"""
    plays: list[GamePlay]
    """new, or changed: each replaces the play with its `play_id`"""
    gone: list[GamePlayId]
    """taken back by the NBA"""


class LivePlaysData(Message):
    """What one call for the plays did."""

    changes: list[PlaysChange]
    """a game whose plays did not change is not here"""
    unread: list[NbaGameId]
    """asked for, and the NBA's file could not be read, or its plays could not be stored. The next live-stats
    answer names them again"""


class LivePlaysResponse(Message):
    """The answer of a live-plays call."""

    status: ApiStatus
    message: str
    data: LivePlaysData
