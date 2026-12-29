"""
ESPN's box score of a finished NBA game (site.api.espn.com, no auth).

Asked by the nightly box score settlement (pipelines/box_score_settlement.py)
about a game whose stored line and season total disagree, when the NBA's own
box score does not settle it. ESPN's is the second opinion that was there to
read on 2026-12-08: Ty Jerome's 3 turnovers on 2026-11-29 and Walter Clayton
Jr.'s 2 on 2026-12-02, each one more than the NBA's game log has.

Two calls. The day's scoreboard, to find ESPN's event for the game by its two
teams (`find_event`; about 240 KB), and the event's summary, whose
`boxscore.players` lists each team's athletes with their line as strings
("3", "4-15"; about 440 KB with everything else a summary carries).
`parse_espn_box_score` is pure and fixture-tested against a real payload cut to
its box score (tests/fixtures/espn_summary_2026-11-29_lal_mem.json).

Both go through the proxy the injury list uses, when one is set: ESPN has
answered this service's cloud egress with 403 since 2026-12-02
(`espn_injuries.injuries_proxies`). One attempt each, outside the retry and the
circuit breaker: the settlement asks again the next night, and a box score that
will not load must not open ESPN's circuit for the pipelines after it.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Optional

import requests  # noqa: TID251 ESPN's client

from pipelines.extractors.base import BaseExtractor
from pipelines.extractors.espn_injuries import injuries_proxies
from cv_core.espn_vocab import normalize_nba_abbrev

ESPN_SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"
ESPN_SUMMARY_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/summary"
_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# The key ESPN gives each column of an athlete's line -> the stat it is here.
_NUMBERS: dict[str, str] = {
    "points": "pts", "rebounds": "reb", "assists": "ast",
    "steals": "stl", "blocks": "blk", "turnovers": "tov",
}
# Columns written "made-attempted".
_MADE_ATTEMPTED: dict[str, tuple[str, str]] = {
    "fieldGoalsMade-fieldGoalsAttempted": ("fgm", "fga"),
    "threePointFieldGoalsMade-threePointFieldGoalsAttempted": ("fg3m", "fg3a"),
    "freeThrowsMade-freeThrowsAttempted": ("ftm", "fta"),
}
_STAT_COUNT = len(_NUMBERS) + 2 * len(_MADE_ATTEMPTED)


def find_event(scoreboard: dict, teams: set[str]) -> Optional[str]:
    """ESPN's id for the finished game between these two teams (NBA tricodes) on a day's scoreboard, or None.

    By the pair, not by who was home: at a neutral site the NBA's schedule and
    ESPN can name the sides differently, and two teams meet once a day.
    """
    for event in scoreboard.get("events") or []:
        if ((event.get("status") or {}).get("type") or {}).get("completed") is not True:
            continue
        for competition in event.get("competitions") or []:
            playing = {
                normalize_nba_abbrev((side.get("team") or {}).get("abbreviation") or "")
                for side in competition.get("competitors") or []
            }
            if playing == teams and event.get("id"):
                return str(event["id"])
    return None


def _line(keys: list[str], values: list[Any]) -> Optional[dict[str, int]]:
    """An athlete's twelve numbers, or None when any of them is missing or not a number."""
    line: dict[str, int] = {}
    try:
        for key, value in zip(keys, values):
            if key in _NUMBERS:
                line[_NUMBERS[key]] = int(value)
            elif key in _MADE_ATTEMPTED:
                made, attempted = str(value).split("-")
                line[_MADE_ATTEMPTED[key][0]], line[_MADE_ATTEMPTED[key][1]] = int(made), int(attempted)
    except (TypeError, ValueError):
        return None
    return line if len(line) == _STAT_COUNT else None


def parse_espn_box_score(summary: dict) -> dict[int, dict[str, int]]:
    """{ESPN athlete id: his line} for everyone the summary's box score has a whole line for.

    An athlete ESPN marks as not having played has no numbers and is left out,
    and so is one whose line cannot be read whole: a caller that does not find
    its player has no box score for him, which is the truth.
    """
    lines: dict[int, dict[str, int]] = {}
    for team in (summary.get("boxscore") or {}).get("players") or []:
        for group in team.get("statistics") or []:
            keys = group.get("keys") or []
            for entry in group.get("athletes") or []:
                if entry.get("didNotPlay"):
                    continue
                athlete_id = (entry.get("athlete") or {}).get("id")
                line = _line(keys, entry.get("stats") or [])
                if line is None or not str(athlete_id or "").isdigit():
                    continue
                lines[int(athlete_id)] = line
    return lines


class ESPNBoxScoreExtractor(BaseExtractor):
    """Reads finished games' box scores. One instance serves one night's pass: it keeps the scoreboards it read."""

    def __init__(self):
        super().__init__("espn_box_score")
        self._scoreboards: dict[date, dict] = {}

    def extract(self, **kwargs: Any) -> Any:
        """Not used directly - use `box_score`."""
        raise NotImplementedError("Use box_score")

    def _get(self, url: str, params: dict[str, str], timeout: int) -> dict:
        proxies = injuries_proxies()
        response = requests.get(
            url,
            params=params,
            headers={"User-Agent": _USER_AGENT, "Accept": "application/json"},
            timeout=timeout,
            proxies=proxies,
        )
        response.raise_for_status()
        self.log.info(
            "request_complete", endpoint=url, params=params, bytes=len(response.content), via_proxy=proxies is not None
        )
        return response.json()

    def box_score(self, game_date: date, teams: set[str], timeout: int = 10) -> Optional[dict[int, dict[str, int]]]:
        """{ESPN athlete id: line} for the finished game between `teams` on `game_date`, or None when ESPN lists none.

        `game_date` is the game's Eastern date, which is the day ESPN's
        scoreboard files it under. Whatever a request raises is the caller's.
        """
        if game_date not in self._scoreboards:
            self._scoreboards[game_date] = self._get(
                ESPN_SCOREBOARD_URL, {"dates": game_date.strftime("%Y%m%d")}, timeout
            )
        event = find_event(self._scoreboards[game_date], teams)
        if event is None:
            self.log.info("espn_event_not_found", game_date=str(game_date), teams=sorted(teams))
            return None
        return parse_espn_box_score(self._get(ESPN_SUMMARY_URL, {"event": event}, timeout))
