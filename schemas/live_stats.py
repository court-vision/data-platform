"""
The live push: what POST /v1/internal/pipelines/live-stats answers, and the night's sheet it carries.

gofer's clock reads the answer and hands the sheet to the live wire, which streams it to the open
screens, whole when a screen connects and after that only what changed (services/live_sheet.py).

These models are the only place the messages are described. `api/contract.py` writes them out as this
service's contract, the type registry (court-vision/typestry) generates the Go types gofer reads and
the TypeScript types the browser reads from that, and CI publishes a change
(.github/workflows/contract.yml). So what a field is and what an id counts are said here, in the
docstrings and descriptions, and show up beside the type on the other side.

**A change has to suit a build that doesn't have it yet**: an open tab keeps the build it loaded, and the
services deploy at different times. So a message only gains fields that may be left out (`= None`), and
gofer's build has to have a new one before it can pass it on. What is going away is marked
`deprecated` in one release and deleted in a later one. The registry's check refuses the rest.
"""

from __future__ import annotations

from typing import Annotated, Optional

from pydantic import BaseModel, ConfigDict, Field

from .common import ApiStatus
from .flows import NightState

# ------------------------------- ids ------------------------------- #
# Named (`type`), so each stays a type of its own in the contract, in Go and in TypeScript, where one
# can't be passed for another.

type NbaPlayerId = Annotated[int, Field(description="a player in the NBA's numbering (nba.players.id)")]
type EspnPlayerId = Annotated[int, Field(description="a player in ESPN's numbering, not the NBA's")]
type NbaGameId = Annotated[str, Field(description="a game in the NBA's numbering (nba.games.game_id)")]


class Message(BaseModel):
    """A string under a field is its description in the contract."""

    model_config = ConfigDict(use_attribute_docstrings=True, use_enum_values=True)


class LiveSheetGame(Message):
    """A game's newest score snapshot (nba.live_game_score_snapshots)."""

    game_id: NbaGameId
    home_team: str
    away_team: str
    home_score: int
    away_score: int
    period: Optional[int]
    game_clock: Optional[str]
    """time left in the period, an ISO 8601 duration as the NBA writes it (PT07M23.00S)"""
    game_status: int
    """1 scheduled, 2 in play, 3 final"""
    captured_at: Optional[str]
    """when the snapshot was taken: UTC, written without an offset"""


class LiveSheetLine(Message):
    """One player's line in one game as the run left it: the fields of the backend's GET
    /v1/live/players/today (LivePlayerItem), so a screen can lay it over the answer it holds."""

    player_id: NbaPlayerId
    espn_id: Optional[EspnPlayerId]
    player_name: str
    game_id: NbaGameId
    game_date: str
    """the night, an Eastern date (YYYY-MM-DD)"""
    game_status: int
    """1 scheduled, 2 in play, 3 final"""
    period: Optional[int]
    game_clock: Optional[str]
    """time left in the period, an ISO 8601 duration as the NBA writes it (PT07M23.00S)"""
    fpts: int
    pts: int
    reb: int
    ast: int
    stl: int
    blk: int
    tov: int
    min: int
    fgm: int
    fga: int
    fg3m: int
    fg3a: int
    ftm: int
    fta: int
    last_updated: Optional[str]
    """when the line was written, which every run does: UTC, written without an offset"""


class LiveSheet(Message):
    """The night as a live run left it, or the part of it that changed."""

    game_date: str
    """the night, an Eastern date (YYYY-MM-DD)"""
    written_at: Optional[str]
    """the newest stamp on the sheet: UTC, written without an offset"""
    games: list[LiveSheetGame]
    lines: list[LiveSheetLine]


class LiveStatsData(Message):
    """What one call for the live stats did."""

    pipeline_name: str
    status: str
    """how the run went, or "skipped" when the route answered without one"""
    records_processed: int = 0
    games_total: int = 0
    all_games_complete: bool = False
    """every game of the night is final"""
    duration_seconds: Optional[float] = None
    quiet: bool = False
    """No game is on: no games today, more than 15 minutes before the first tip, or every game final and
    stored. Nothing was read, and gofer asks every 15 s instead of every 5 until an answer isn't quiet. A
    run that read box scores, or lost the run lock to one that is reading them, is not quiet."""
    sheet: Optional[LiveSheet] = None
    """the night as this run left it; null when nothing ran, or when it could not be read back"""
    plays_due: Optional[list[NbaGameId]] = None
    """The games whose plays are to be read now: those in play, and those just over until their plays
    have been read to the end or the night has settled (its box scores stored for good, 15 minutes after
    the last final; the night's own run reads what is left). Only named beside a sheet. gofer asks POST /v1/internal/live-plays for them, beside this call's own
    beat, so a slow read of the plays holds up no stat line. Null when there are none."""
    night: Optional[NightState] = None
    """where the night stands, for the flow that runs it; null before the games start, on a day without
    any, and when it could not be read"""


class LiveStatsResponse(Message):
    """The answer of a live-stats call."""

    status: ApiStatus
    message: str
    data: LiveStatsData
