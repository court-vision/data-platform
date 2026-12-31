"""
Ideas page schemas: what has been tried on the pricing model, and what came of
it. The engine keeps the list and the log (the features repo's
`engine/experiments/`); services/facts/model_ideas.py puts them in the page's shape.
"""

from __future__ import annotations

from datetime import date
from typing import Literal, Optional

from pydantic import Field

from schemas.common import ApiModel, ApiStatus

When = Literal["tonight", "tipoff", "week", "month", "rest_of_season"]
Aim = Literal["points", "minutes", "chance"]
Figure = Literal["points", "minutes", "points_at_his_minutes", "chance", "games", "pickups", "close_calls"]
Reads = Literal["better", "maybe_better", "same", "maybe_worse", "worse"]
Verdict = Literal["better", "mixed", "same", "worse"]


class ModelIdeaHeld(ApiModel):
    """The model with the idea against the model without it, on the same nights. For a part that
    is live, with it is the live model."""

    without: float = Field(description="A typical miss, Brier's score for a chance, points a pickup, or a share of calls")
    with_it: float
    gain: float = Field(description="How much better the model is with it, as a share: under 0 is worse")
    noise: float = Field(description="How far luck alone moves that share (one standard error)")
    better: int = Field(description="The seasons it is better in")
    seasons: int
    reads: Reads = Field(description="better or worse: three times the noise, in three seasons of four; "
                                     "maybe: twice; same: neither, or too small to matter")


class ModelIdeaMark(ModelIdeaHeld):
    """One line of the scoreboard."""

    when: When = Field(description="tonight: priced that morning; tipoff: the same nights as the lineups lock")
    figure: Figure


class ModelIdeaGroup(ModelIdeaHeld):
    """Tonight's points for the players alike in one way."""

    by: str = Field(description="average_minutes, age, games (played this season) or missed (in a row)")
    key: str


class ModelIdeaRun(ApiModel):
    """One run of an idea over past seasons."""

    on: date
    current: bool = Field(description="It was held to the model that is live now")
    seasons: list[str]
    nights: int
    lines: int
    variants: int = Field(description="The sets of values it was tried with")
    values: dict[str, float] = Field(description="The best of them over every season: what would go live, or what "
                                                 "takes a live part away")
    agreed: int = Field(description="The seasons whose values, picked on all the others, were those too")
    verdict: Verdict
    board: list[ModelIdeaMark]
    groups: list[ModelIdeaGroup]


class ModelIdea(ApiModel):
    id: str
    name: str
    why: str
    kind: Literal["new", "live"] = Field(description="live: a part of the model, tried by taking it away")
    since: Optional[date] = Field(description="The day a live part went live, when it is known")
    aim: Aim = Field(description="What it is meant to move: its values are picked on this")
    needs: Optional[str] = Field(description="What the engine has to learn before it can be tried")
    runs: list[ModelIdeaRun] = Field(description="The newest first")


class ModelIdeaEarlier(ApiModel):
    """An idea measured before the scoreboard, on the next game's line alone."""

    group: str
    name: str
    gain: float = Field(description="How much smaller the typical miss was with it, as a share")
    low: float
    high: float
    helps: bool = Field(description="Told apart from luck, and enough to matter")


class ModelIdeas(ApiModel):
    model: str = Field(description="The weights the engine prices on")
    ideas: list[ModelIdea]
    earlier: list[ModelIdeaEarlier]


class ModelIdeasResponse(ApiModel):
    status: ApiStatus
    message: str
    data: ModelIdeas
