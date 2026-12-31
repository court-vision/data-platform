"""
Projected against actual, for the dashboard's Model page: the season's nights,
one night's players and one player's nights. Built by services/pages/model_lines.py.

A line is a list of numbers in the order of `LineSeason.figures`, and says what
a player does if he plays.
"""

from __future__ import annotations

from datetime import date
from typing import Optional

from pydantic import Field

from schemas.common import ApiModel
from schemas.model_scores import ModelFinding


class LineIdea(ApiModel):
    """A live part of the model: an idea that was adopted."""

    id: str
    name: str
    short: str
    since: Optional[date]


class LineStep(ApiModel):
    """One of the steps a projection is built in."""

    key: str
    name: str
    what: str = Field(description="What it does, in a line")
    ideas: list[LineIdea] = Field(description="The adopted ideas behind it; empty when the engine did not tell them")


class LineSteps(ApiModel):
    """A night's lines after each step, in the order of `LineSeason.steps`."""

    after: list[list[float]] = Field(description="Summed over the players who played, a list of figures a step")
    squared: list[list[float]] = Field(description="The squares of the misses left, summed")


class LineNight(ApiModel):
    """A night's lines, summed over the players who played."""

    game_date: date
    lines: int = Field(description="Players who played")
    projected: list[float]
    actual: list[float]
    squared: list[float] = Field(description="The squares of the misses")
    steps: Optional[LineSteps] = Field(description="None: the night was scored without them")
    changes: list[str] = Field(description="What went live in the model between the night before and this one")


class LineName(ApiModel):
    player_id: int
    name: str
    team: str


class LineSeason(ApiModel):
    season: str
    figures: list[str] = Field(description="What a line's numbers are, in order: points (fantasy), min, pts, ...")
    steps: list[LineStep]
    nights: list[LineNight] = Field(description="Oldest first")
    players: list[LineName] = Field(description="Everyone with a line this season, by name")
    findings: list[ModelFinding] = Field(description="What has been wrong with the model for weeks")
    finding_days: int = Field(description="How many days they are read over")


class LineSeasonResponse(ApiModel):
    """Response for GET /v1/dashboard/model/lines."""

    status: str
    message: str
    data: LineSeason


class PlayerLine(ApiModel):
    """One player's line on one night."""

    team: str
    chance: float = Field(description="That he plays, as it was said that morning")
    projected: list[float]
    actual: Optional[list[float]] = Field(description="None: he did not play")


class LinePlayer(PlayerLine):
    player_id: int
    name: str
    steps: Optional[list[list[float]]] = Field(description="His line after each of the night's steps. None: not told "
                                                            "for him that night")


class LineNightDetail(ApiModel):
    game_date: date
    steps: list[str] = Field(description="The steps its players' own are told in, by key. Where they are not those of "
                                         "`LineSeason.steps`, the night is still told in an older model's")
    players: list[LinePlayer]


class LineNightResponse(ApiModel):
    """Response for GET /v1/dashboard/model/lines/nights/{game_date}."""

    status: str
    message: str
    data: LineNightDetail


class LinePlayerNight(PlayerLine):
    game_date: date


class LinePlayerDetail(ApiModel):
    player_id: int
    name: str
    team: str
    nights: list[LinePlayerNight] = Field(description="Oldest first")


class LinePlayerResponse(ApiModel):
    """Response for GET /v1/dashboard/model/lines/players/{player_id}."""

    status: str
    message: str
    data: LinePlayerDetail
