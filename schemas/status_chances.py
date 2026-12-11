"""
Chance by status schemas: how often a player given each injury status played,
against the fixed table every price is capped by (pricing engine step 8a,
shadow). Built by services/status_chances.py, which says how each number is
made.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal, Optional

from pydantic import Field

from schemas.common import ApiModel


class StatusGroup(ApiModel):
    """One status at one read, for one group of players."""

    players: int = Field(description="Graded (player, game date) pairs with this status at the read")
    played: int = Field(description="Of those, how many played")
    share: Optional[float] = Field(description="played / players; None when no player had it")
    fitted: Optional[float] = Field(
        description="The share pulled toward the fixed table by `prior` samples; None for a status that sets no cap",
    )


class StatusChance(ApiModel):
    """One status at one read."""

    status: str
    fixed: Optional[float] = Field(description="The fixed table's cap; None for a status that sets none")
    everyone: StatusGroup
    regulars: StatusGroup = Field(description="Players in a regular role on the date (see `role_*`)")
    others: StatusGroup


class StatusChanceCheck(ApiModel):
    """The held-out check: fit on the earlier dates, score both tables on the later ones."""

    fit_since: Optional[date] = None
    fit_until: Optional[date] = None
    test_since: Optional[date] = None
    test_until: Optional[date] = None
    fit_players: int = Field(default=0, description="Capped-status samples the check's table was fitted on")
    test_players: int = Field(default=0, description="Capped-status samples both tables were scored on")
    brier_fixed: Optional[float] = Field(default=None, description="The fixed table's Brier score on the later dates")
    brier_status: Optional[float] = Field(default=None, description="The table fitted by status alone, scored the same")
    brier_role: Optional[float] = Field(default=None, description="The table fitted by status and role, scored the same")
    beats_fixed: bool = Field(default=False, description="brier_role < brier_fixed")
    role_helps: bool = Field(default=False, description="brier_role < brier_status")


class StatusChanceRead(ApiModel):
    read: Literal["morning", "tip"] = Field(description="morning: the verdict at 10 AM ET; tip: at the tip")
    statuses: list[StatusChance] = Field(description="The fixed table's order, then the statuses that set no cap")
    check: StatusChanceCheck


class StatusChances(ApiModel):
    days: int
    since: date
    until: date
    generated_at: datetime
    available: bool = Field(description="False until a covered date's games have their lines in")
    dates: int = Field(description="Covered game dates with graded players")
    prior: float = Field(description="How many samples of the fixed table each fitted chance starts from")
    role_days: int = Field(description="A regular played `role_games` games in the `role_days` days before the date")
    role_games: int
    role_minutes: float = Field(description="...averaging at least this many minutes in them")
    reads: list[StatusChanceRead]
    gate_met: bool = Field(description="The table fitted by status and role beats the fixed one on held-out dates at both reads")


class StatusChancesResponse(ApiModel):
    """Response for GET /v1/dashboard/availability/status-chances."""

    status: str
    message: str
    data: StatusChances
