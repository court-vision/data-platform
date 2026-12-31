"""
Model page schemas: how the pricing model's stored lines did against what
happened. Built by services/facts/model_scores.py, which says how each number is
made.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Optional

from pydantic import Field

from schemas.common import ApiModel, ApiStatus


class ModelMeasure(ApiModel):
    """One measure over the lines of the players who played, as averages a line."""

    key: str = Field(description="points, minutes, points_at_his_minutes or a stat")
    lines: int
    said: float
    had: float
    miss: float = Field(description="How far off a line is, whichever way")
    lean: float = Field(description="said - had: over 0, the model runs high")
    noise: Optional[float] = Field(description="How far the lean could be off by luck (one standard error); "
                                               "None from a single night")
    clear: bool = Field(description="The lean is at least twice its noise")


class ModelChance(ApiModel):
    """The chance to play, over every player whose team played."""

    players: int
    said: float = Field(description="The average chance said")
    played: float = Field(description="The share who played")
    lean: float
    noise: Optional[float]
    clear: bool
    brier: float = Field(description="The average squared gap between the chance and what happened: 0 is perfect")


class ModelChanceBin(ApiModel):
    """The players said to play about this often."""

    from_chance: float
    to_chance: float
    players: int
    said: float
    played: float
    noise: Optional[float]
    clear: bool


class ModelGroup(ApiModel):
    """The players alike in one way."""

    by: str = Field(description="minutes (said), age, games (played this season) or missed (in a row)")
    key: str
    points: Optional[ModelMeasure] = Field(description="None when none of them played")
    minutes: Optional[ModelMeasure]
    chance: ModelChance


class ModelAgainstAverage(ApiModel):
    """The line beside the simplest one there is, over the players with five games or more."""

    key: str = Field(description="points or minutes")
    lines: int
    typical: float = Field(description="The typical miss, big ones counting for more (root mean square)")
    average_typical: float = Field(description="The same for each player's average so far this season")
    lean: float
    average_lean: float


class ModelNight(ApiModel):
    """One night in the chart."""

    game_date: date
    version: str = Field(description="What the lines were built with")
    lines: int
    points_miss: Optional[float]
    points_lean: Optional[float]
    minutes_lean: Optional[float]
    trailing_lean: Optional[float] = Field(description="The points lean over the four weeks ending this night")
    new_weights: Optional[list[str]] = Field(
        description="When the lines came from other weights than the night before's: what is new in them "
                    "(empty when some were only taken out). The chances by status, refitted daily, don't count"
    )


class ModelFinding(ApiModel):
    """Something wrong with the model that has lasted."""

    key: str
    title: str
    detail: str


class ModelScorecard(ApiModel):
    available: bool = Field(description="False until a night has been scored")
    season: str
    days: Optional[int] = Field(description="The days read; None for the whole season")
    days_ahead: int = Field(description="How long before each night its lines were stored")
    generated_at: datetime
    since: Optional[date] = None
    until: Optional[date] = None
    nights: int = 0
    players: int = Field(default=0, description="Every player whose team played, summed over the nights")
    played: int = 0
    version: Optional[str] = Field(default=None, description="What the newest night's lines were built with")
    scored_at: Optional[datetime] = None
    points: Optional[ModelMeasure] = None
    minutes: Optional[ModelMeasure] = None
    points_at_his_minutes: Optional[ModelMeasure] = Field(
        default=None, description="The points miss had his minutes been known: what is left once playing time is right")
    stats: list[ModelMeasure] = Field(default_factory=list)
    against_average: list[ModelAgainstAverage] = Field(default_factory=list)
    chance: Optional[ModelChance] = None
    chance_bins: list[ModelChanceBin] = Field(default_factory=list, description="The surest first")
    groups: list[ModelGroup] = Field(default_factory=list)
    by_night: list[ModelNight] = Field(default_factory=list, description="Oldest first")
    findings: list[ModelFinding] = Field(
        default_factory=list,
        description="Always over the last `finding_days` days of each night's own morning, whatever is asked")
    finding_days: int


class ModelScorecardResponse(ApiModel):
    """Response for GET /v1/dashboard/model."""

    status: str
    message: str
    data: ModelScorecard


class ModelPrice(ApiModel):
    """What the model said of a player's game at one moment of the day."""

    at: Optional[datetime] = Field(description="None: the morning's stored line, on a night whose prices were not kept")
    chance: float
    minutes: float
    points: float


class ModelNightPlayer(ApiModel):
    """What was said of one player, and what he did."""

    player_id: int
    name: str
    team: Optional[str]
    chance: float
    minutes: float
    points: float
    had_minutes: Optional[float] = Field(description="None: he did not play")
    had_points: Optional[float]
    prices: list[ModelPrice] = Field(
        description="Every price his game had that day, oldest first and never empty: the morning's, then each one "
                    "that had moved enough to matter, until tip-off. `chance`, `minutes` and `points` above are the "
                    "morning's as stored, which is what the scores judge")


class ModelNightDetail(ApiModel):
    game_date: date
    version: str
    previous: Optional[date] = Field(description="The scored night before this one")
    next: Optional[date]
    players: list[ModelNightPlayer] = Field(
        description="The widest miss in points first, then those who sat, the surest to play first")


class ModelNightResponse(ApiModel):
    """Response for GET /v1/dashboard/model/nights/{game_date}."""

    status: str
    message: str
    data: ModelNightDetail


class NightPricesKept(ApiModel):
    game_date: date
    players: int = Field(description="Players whose game that night is still to come")
    kept: int = Field(description="Prices stored: first ones of the day, and those that moved")
    rest_until: Optional[datetime] = Field(
        description="Set once every game of the day has begun: gofer does not call again before then")


class NightPricesResponse(ApiModel):
    """Response for POST /v1/internal/night-prices."""

    status: ApiStatus
    message: str
    data: NightPricesKept
