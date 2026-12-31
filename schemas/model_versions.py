"""
Versions page schemas: the pricing model's numbers fitted again, how each refit
did on past seasons, and which of them the engine prices from
(services/facts/model_versions.py).
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal, Optional

from pydantic import Field

from schemas.common import ApiModel, ApiStatus
from schemas.model_ideas import ModelIdeaGroup, ModelIdeaMark, Verdict


class ModelVersionMoved(ApiModel):
    """One number of the model that a refit moved."""

    name: str = Field(description="Where it sits in the engine's coefficients: minutes.half_life")
    was: float
    now: float
    steps: float = Field(description="How far that is: 1 is as far as the number could reasonably have been off by")


class ModelVersionTrial(ApiModel):
    """A refit beside the numbers in force on the nights since it was made, which neither had seen."""

    nights: list[date]
    takes: int = Field(description="How many nights a trial takes")
    lines: int
    board: list[ModelIdeaMark] = Field(description="Points, minutes and the chance to play, priced that morning. Empty "
                                                   "after one night, which says nothing of luck")
    outcome: Literal["running", "held", "harmed"]


class ModelVersionEntry(ApiModel):
    """One refit of the model, held to the version that was in force when it was fitted."""

    id: int
    created_at: datetime
    held_to: Optional[int] = Field(description="The version it was scored against. Null: the engine's own file")
    of_this_file: bool = Field(description="It is a refit of the file the engine carries now. One of an older file "
                                           "lacks what the model gained since, and can't be adopted")
    in_force: bool = Field(description="The engine prices from it")
    adopted_at: Optional[datetime]
    adopted_by: Optional[str] = Field(description="trial: by itself, after its trial. dashboard: by hand")
    dropped_at: Optional[datetime]
    on_trial: bool = Field(description="It is being tried on new games, and goes live by itself if it does no harm")
    trial: Optional[ModelVersionTrial] = Field(description="How it did on new games. Null: no night yet, or never tried")
    seasons: list[str]
    nights: int
    lines: int
    verdict: Verdict
    passes: bool = Field(description="Better at something, and worse at nothing and for no group of players by more "
                                     "than 0.2%")
    board: list[ModelIdeaMark]
    groups: list[ModelIdeaGroup]
    moved: list[ModelVersionMoved] = Field(description="The furthest first")


class ModelVersions(ApiModel):
    file: str = Field(description="The version of the file the engine carries: what it prices from with none adopted")
    in_force: Optional[int] = Field(description="The version it prices from. Null: that file")
    before: Optional[int] = Field(description="The version it goes back to when that one is dropped. Null: that file")
    versions: list[ModelVersionEntry] = Field(description="The newest first")


class ModelVersionsResponse(ApiModel):
    status: ApiStatus
    message: str
    data: ModelVersions
