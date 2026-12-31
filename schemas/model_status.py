"""
The Chance to play page's table by injury status: what prices use for each
(services/facts/status_chances.py).
"""

from __future__ import annotations

from datetime import date
from typing import Optional

from pydantic import Field

from schemas.common import ApiModel, ApiStatus


class ModelStatusRole(ApiModel):
    """One status, for the regulars or for everybody else."""

    chance: float = Field(description="The chance to play that prices use")
    fitted: bool = Field(description="It comes from the fit. False: it is the one set by hand, because too few had the "
                                     "status, or because he is out, which is never fitted")
    players: int = Field(description="How many had the status at 10 AM ET on the days of the fit, a player once a game day")
    played: int = Field(description="Of those, how many played")


class ModelStatusChance(ApiModel):
    """One injury status."""

    status: str
    hand_set: float = Field(description="The chance set by hand, which the fit has to beat")
    regulars: ModelStatusRole
    others: ModelStatusRole


class ModelStatusChances(ApiModel):
    """The chance to play behind each injury status, from the newest fit that beat the hand-set chances."""

    fitted_on: Optional[date] = Field(description="The morning it was fitted. None: no fit is in use, and every chance is "
                                                  "the one set by hand")
    since: Optional[date] = Field(description="The first game date it was fitted on")
    until: Optional[date]
    dates: int
    test_players: int = Field(description="How many players it was checked on: those of the later third of its dates, "
                                          "after a fit on the earlier two thirds")
    brier_hand_set: Optional[float] = Field(description="How the hand-set chances did on them: 0 is perfect, 0.25 is a "
                                                        "coin flip")
    brier_fitted: Optional[float] = Field(description="And how the fitted ones did")
    passed_over: Optional[date] = Field(description="The day of the newest fit, when it was not adopted: it did worse than "
                                                    "the hand-set chances, or somebody took it out")
    statuses: list[ModelStatusChance]


class ModelStatusChancesResponse(ApiModel):
    """Response for GET /v1/dashboard/model/status-chances."""

    status: ApiStatus
    message: str
    data: ModelStatusChances
