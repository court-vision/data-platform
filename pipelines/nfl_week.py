"""
Football's week ahead, from ESPN: who plays where and how he is, the schedule, and ESPN's own projections of the week
that is on and every one after it.

Three requests, two of them small, and rows that say nothing new are left alone, so it can run every hour: how a player is
today changes until kickoff. What happened comes from nflverse at night (`pipelines/nfl_stats.py`), and which of the two has
the say on a column is `services/nfl_store.py`'s.
"""

from __future__ import annotations

from datetime import datetime, timezone

from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.extractors.espn_nfl import EspnNflExtractor
from pipelines.transformers import nfl
from services import nfl_store

#: ESPN lists some 1,070 players at a lineup's positions. An answer with far fewer isn't the list, and going by it would take
#: everybody else off his team
FEWEST_PLAYERS = 500


class NflWeekPipeline(BasePipeline):
    config = PipelineConfig(
        name="nfl_week",
        display_name="Football: the week ahead",
        description="ESPN's football players, injuries, schedule and projections for this week and the ones ahead",
        target_table="nfl.week_reports",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="nfl-week",
        timeout_seconds=300,
    )

    def __init__(self) -> None:
        super().__init__()
        self.espn = EspnNflExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        season, week = self.espn.current_week()
        week = min(max(week, 1), nfl.WEEKS)
        pro_teams = self.espn.pro_teams(season)
        listed = self.espn.players(season, range(week, nfl.WEEKS + 1))
        players = {p["id"]: p for p in [*nfl.defenses(pro_teams), *nfl.players_from_espn(listed)]}
        if len(players) < FEWEST_PLAYERS:
            raise RuntimeError(f"ESPN listed {len(players)} football players, which can't be all of them")
        games = nfl.games_from_espn(pro_teams, season, datetime.now(timezone.utc))
        written = {
            "players": nfl_store.store_listed(list(players.values())),
            "games": nfl_store.store_schedule(games),
            "lines": nfl_store.store_lines(nfl.espn_lines(listed, season), nfl.Slate(games)),
        }
        ctx.increment_records(sum(written.values()))
        ctx.log.info("nfl_week_stored", season=season, week=week, listed=len(players), **written)
