"""
ESPN's fantasy baseball API: every player with what he did in each game, ESPN's word on who starts, and its projection of the
rest of the season.
"""

from __future__ import annotations

from collections.abc import Iterator

from cv_core.sports.mlb import MLB
from pipelines.extractors.espn_fantasy import EspnFantasyExtractor

#: More than ESPN lists (5,690 in 2024, the most yet)
PLAYERS = 10_000
#: How many of his team's last games each player comes with his lines of: ESPN corrects a line for a day or two after its game
RECENT = 4
#: More than a season has games or scoring periods
SEASON = 220
#: How many players' whole season one answer holds: some 5 MB
PAGE = 100


class EspnMlbExtractor(EspnFantasyExtractor):
    sport = MLB
    defaults = 2

    def players(self, season: int, period: int) -> list[dict]:
        """Everybody ESPN lists: how he is today, who ESPN says starts, its projection of the rest of the season, and the
        lines of his team's last games. One answer of some 10 MB, 1 on the wire."""
        # a split's id: the source (1: projected), the kind (0: the season) and the season
        return self._players(season, period, limit=PLAYERS,
                             filterStatsForTopScoringPeriodIds={"value": RECENT, "additionalValue": [f"10{season}"]})

    def season(self, season: int) -> Iterator[list[dict]]:
        """Everybody ESPN lists for a season with the line of every game of it, a page of players at a time."""
        offset = 0
        while page := self._players(season, SEASON, limit=PAGE, offset=offset,
                                    filterStatsForTopScoringPeriodIds={"value": SEASON, "additionalValue": []}):
            yield page
            offset += PAGE
