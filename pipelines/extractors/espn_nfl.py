"""
ESPN's fantasy football API, of what it says without a league or a sign-in: its players, the schedule and its
own projections.

The host is the one our leagues are read from (`lm-api-reads.fantasy.espn.com`), which answers the service directly;
ESPN's site API, which refuses it, is not needed for football. One answer holds every player with as many weeks'
projections as asked for (some 1.5 MB on the wire for a whole season).
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any, Optional

import requests  # noqa: TID251 ESPN's client

from core.settings import settings
from cv_core.resilience import NetworkError, RateLimitError, ServerError, espn_api_circuit, with_retry
from pipelines.extractors.base import BaseExtractor

GAME = "https://lm-api-reads.fantasy.espn.com/apis/v3/games/ffl"
#: The lineup slots whose players are read: QB, RB, WR, TE, D/ST and K
SLOTS = (0, 2, 4, 6, 16, 17)
#: More than ESPN lists at those slots (1,072 in December 2026)
PLAYERS = 2500


class EspnNflExtractor(BaseExtractor):
    """What ESPN's fantasy football API tells anybody."""

    def __init__(self) -> None:
        super().__init__("espn_nfl")

    def extract(self, **kwargs: Any) -> Any:
        raise NotImplementedError("Use current_week, players or pro_teams")

    def current_week(self) -> tuple[int, int]:
        """ESPN's season and scoring period now. Before the season it is week 0 or 1, after it the last."""
        season = self._get(GAME)["currentSeason"]
        return int(season["id"]), int(season["currentScoringPeriod"]["id"])

    def pro_teams(self, season: int) -> list[dict]:
        """The 32 teams, each with its games by scoring period."""
        return self._get(f"{GAME}/seasons/{season}", params={"view": "proTeamSchedules_wl"})["settings"]["proTeams"]

    def players(self, season: int, weeks: Sequence[int]) -> list[dict]:
        """Every player at a lineup's position, with ESPN's projection for each of these weeks. A past week's is the last
        one ESPN made before its games."""
        asked = {"players": {
            "limit": PLAYERS, "filterSlotIds": {"value": list(SLOTS)}, "sortPercOwned": {"sortAsc": False, "sortPriority": 1},
            # a split's id: the source (1: projected), the kind (1: one week), the season and the week
            "filterStatsForTopScoringPeriodIds": {"value": 1, "additionalValue": [f"11{season}{week}" for week in weeks]}}}
        answer = self._get(f"{GAME}/seasons/{season}/segments/0/leaguedefaults/3",
                           params={"view": "kona_player_info", "scoringPeriodId": weeks[0] if weeks else 1},
                           headers={"X-Fantasy-Filter": json.dumps(asked)})
        return [entry["player"] for entry in answer.get("players") or [] if entry.get("player")]

    @with_retry(max_attempts=settings.retry_max_attempts, base_delay=settings.retry_base_delay, max_delay=settings.retry_max_delay)
    @espn_api_circuit
    def _get(self, url: str, params: Optional[dict] = None, headers: Optional[dict] = None) -> dict:
        try:
            response = requests.get(url, params=params, headers=headers, timeout=settings.http_timeout)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            raise NetworkError(f"ESPN did not answer: {type(e).__name__}") from e
        if response.status_code == 429:
            raise RateLimitError("ESPN rate limited")
        if response.status_code >= 500:
            raise ServerError("ESPN server error", status_code=response.status_code)
        response.raise_for_status()
        return response.json()
