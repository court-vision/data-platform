"""
ESPN's fantasy football API: its players with its own projections. One answer holds every player with as many weeks'
projections as asked for (some 1.5 MB on the wire for a whole season).

ESPN's site API, which refuses the service, is not needed for football.
"""

from __future__ import annotations

from collections.abc import Sequence

from cv_core.sports.nfl import NFL
from pipelines.extractors.espn_fantasy import EspnFantasyExtractor

#: The lineup slots whose players are read: QB, RB, WR, TE, D/ST and K
SLOTS = (0, 2, 4, 6, 16, 17)
#: More than ESPN lists at those slots (1,072 in December 2026)
PLAYERS = 2500


class EspnNflExtractor(EspnFantasyExtractor):
    sport = NFL
    defaults = 3

    def players(self, season: int, weeks: Sequence[int]) -> list[dict]:
        """Every player at a lineup's position, with ESPN's projection for each of these weeks. A past week's is the last
        one ESPN made before its games."""
        return self._players(
            season, weeks[0] if weeks else 1, limit=PLAYERS, filterSlotIds={"value": list(SLOTS)},
            # a split's id: the source (1: projected), the kind (1: one week), the season and the week
            filterStatsForTopScoringPeriodIds={"value": 1, "additionalValue": [f"11{season}{week}" for week in weeks]})
