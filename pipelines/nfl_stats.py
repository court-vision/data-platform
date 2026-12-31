"""
What happened in football, from nflverse: every player's and defense's line, snaps, scores and betting lines, and what the
injury reports, depth charts and rosters said before each game.

Every night, and it reads the whole season each time: nflverse rebuilds its files nightly, the league corrects a game for days
after it, and a season is 20 seconds. By hand, `seasons` loads past ones, ESPN's projections of them included; the tables are
empty of everything before the first such run.
"""

from __future__ import annotations

from datetime import datetime

from cv_core.sports.nfl import season_on
from pipelines.base import BasePipeline
from pipelines.config import PipelineCategory, PipelineConfig
from pipelines.context import PipelineContext
from pipelines.extractors.espn_nfl import EspnNflExtractor
from pipelines.extractors.nflverse import NflverseExtractor
from pipelines.transformers.lines import EASTERN
from services import nfl_store
from services.nfl_facts import Everybody, espn_lines, read_season


class NflStatsPipeline(BasePipeline):
    config = PipelineConfig(
        name="nfl_stats",
        display_name="Football: what happened",
        description="nflverse's football stats, snaps, scores, injury reports and depth charts, for the season or the ones asked for",
        target_table="nfl.player_weeks",
        category=PipelineCategory.SCHEDULED,
        trigger_slug="nfl-stats",
        timeout_seconds=1800,
    )

    def __init__(self) -> None:
        super().__init__()
        self.nflverse = NflverseExtractor()
        self.espn = EspnNflExtractor()

    def execute(self, ctx: PipelineContext) -> None:
        asked = sorted(set(ctx.options.get("seasons") or ()))
        seasons = asked or [int(season_on(datetime.now(EASTERN).date()))]
        everybody = Everybody.read(self.nflverse, seasons[0])
        for season in seasons:
            lines = espn_lines(season, self.espn) if asked else nfl_store.stored_lines(season)
            read = read_season(season, everybody, self.nflverse, lines)
            written = {
                "players": nfl_store.store_known(read.players),
                "games": nfl_store.store_results(read.games),
                "player_weeks": nfl_store.store_player_weeks(read.player_weeks),
                "week_reports": nfl_store.store_reports(read.week_reports, with_lines=bool(asked)),
            }
            ctx.increment_records(sum(written.values()))
            ctx.log.info("nfl_season_stored", season=season, **written)
