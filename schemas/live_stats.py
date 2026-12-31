"""
The live games: which are coming (GET /v1/internal/live-games/{sport}), and what a read of some of them
answers (POST /v1/internal/live-games/nba), with the night's sheet it carries.

gofer's clock decides when a game is read. It asks for the list once a day and when it starts, reads each
game from a little before its own start, naming the ones it wants, and lets go of a game that is stored.
Nothing here says when to come back: an answer says how each game stands, and the rest is the clock's.

It hands the sheet to the live wire, which streams it to the open
screens, whole when a screen connects and after that only what changed (services/facts/live_sheet.py).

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

from typing import Annotated, Literal, Optional

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from cv_core.flows import Words

from .common import ApiStatus
from .flows import NbaPlayerId, NightState

# ------------------------------- ids ------------------------------- #
# Named (`type`), so each stays a type of its own in the contract, in Go and in TypeScript, where one
# can't be passed for another.

type EspnPlayerId = Annotated[int, Field(description="a player in ESPN's numbering, not the NBA's")]
type NbaGameId = Annotated[str, Field(description="a game in the NBA's numbering (nba.games.game_id)")]
type LiveGameId = Annotated[str, Field(description="a game in its sport's own numbering: the NBA's for basketball "
                                                  "(nba.games.game_id)")]

# ------------------------------- the games to come ------------------------------- #

type LiveSport = Annotated[
    Literal["nba"],
    Field(description="A sport whose games are read while they are on."),
    Words({"nba": "NBA basketball"}),
]

type GameStands = Annotated[
    Literal["ahead", "on", "final", "stored"],
    Field(description="How far a game is, for whoever decides when it is read."),
    Words({
        "ahead": "it hasn't begun",
        "on": "it is being played",
        "final": "it is over, and its numbers can still be corrected: it is read some minutes more",
        "stored": "it is over and stored for good: there is nothing left to read",
    }),
]


class Message(BaseModel):
    """A string under a field is its description in the contract."""

    model_config = ConfigDict(use_attribute_docstrings=True, use_enum_values=True)


class LiveGame(Message):
    """One game, by when it starts and how far it is."""

    game_id: LiveGameId
    starts_at: Optional[AwareDatetime] = None
    """When it is to start. A read's answer says it again, so a game that was moved is waited for at its new time;
    null there when nothing stored says (a preseason game), and what the list said stands. In the list it is
    always given: noon in New York on its day while the league hasn't set a time."""
    stands: GameStands


class LiveGames(Message):
    """The games of tonight and of the next two days."""

    games: list[LiveGame]
    night: Optional[NightState] = None
    """Where tonight stands, once a game of it has begun: a clock that starts after the last game has nothing left
    to read, and still tells the night's flow. Basketball only."""


class LiveGamesResponse(Message):
    """The envelope around the games."""

    status: ApiStatus
    message: str
    data: LiveGames


class LiveGamesAsk(Message):
    """Which games to read."""

    games: list[LiveGameId]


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
    games: Optional[list[LiveGame]] = None
    """How each game of tonight stands now, and any other that was asked for. One that was asked for and isn't here
    is no game of tonight's or of a day to come: it isn't asked for again. Null when that, or the night they
    make up, could not be read: ask again."""
    quiet: Annotated[bool, Field(deprecated=True)] = False
    """Nothing was read: for a clock from before it named its games, which then asks every 15 s instead of every 5."""
    sheet: Optional[LiveSheet] = None
    """the night as this run left it; null when nothing ran, or when it could not be read back"""
    plays_due: Optional[list[NbaGameId]] = None
    """The games whose plays are to be read now: those in play, and those just over until their plays
    have been read to the end or the night has settled (its box scores stored for good, 15 minutes after
    the last final; the night's own run reads what is left). Only named beside a sheet. gofer asks POST /v1/internal/live-plays for them, beside this call's own
    beat, so a slow read of the plays holds up no stat line. Null when there are none."""
    night: Optional[NightState] = None
    """where the night stands, for the flow that runs it; null on a night without games in nba.games (the preseason,
    which no flow runs), and when it could not be read"""


class LiveStatsResponse(Message):
    """The answer of a live-stats call."""

    status: ApiStatus
    message: str
    data: LiveStatsData
