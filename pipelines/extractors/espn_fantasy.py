"""
ESPN's fantasy API, of what it says without a league or a sign-in: a sport's season, schedule and players.

The host is the one our leagues are read from, which answers the service directly. The sports whose facts come from it are one
class each (`espn_nfl.py`, `espn_mlb.py`), with what is that sport's own to ask.
"""

from __future__ import annotations

import json
from typing import Any, ClassVar, Optional

import requests  # noqa: TID251 ESPN's client

from core.settings import settings
from cv_core.resilience import NetworkError, RateLimitError, ServerError, espn_api_circuit, with_retry
from cv_core.sports.base import Sport
from pipelines.extractors.base import BaseExtractor

GAMES = "https://lm-api-reads.fantasy.espn.com/apis/v3/games"


class EspnFantasyExtractor(BaseExtractor):
    """What ESPN's fantasy API tells anybody about one sport."""

    sport: ClassVar[Sport]
    #: Which of ESPN's default leagues the players are asked of. It decides how ESPN scores them, which we don't read
    defaults: ClassVar[int]

    def __init__(self) -> None:
        super().__init__(f"espn_{self.sport.key}")

    def extract(self, **kwargs: Any) -> Any:
        raise NotImplementedError("Use now, pro_teams or players")

    def now(self) -> tuple[int, int]:
        """ESPN's season and scoring period now. Before the season it is period 0 or 1, after it the last."""
        season = self._get(f"{GAMES}/{self.sport.espn_game}")["currentSeason"]
        return int(season["id"]), int(season["currentScoringPeriod"]["id"])

    def pro_teams(self, season: int) -> list[dict]:
        """The sport's teams, each with its games by scoring period."""
        return self._get(self.sport.espn_season_url(season), params={"view": "proTeamSchedules_wl"})["settings"]["proTeams"]

    def _players(self, season: int, period: int, **asked: Any) -> list[dict]:
        """The players `asked` for, in the words of ESPN's own filter, the most owned first."""
        asked = {"players": {"sortPercOwned": {"sortAsc": False, "sortPriority": 1}, **asked}}
        answer = self._get(f"{self.sport.espn_season_url(season)}/segments/0/leaguedefaults/{self.defaults}",
                           params={"view": "kona_player_info", "scoringPeriodId": period},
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
